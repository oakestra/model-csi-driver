package service

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/dustin/go-humanize"
	"github.com/modelpack/model-csi-driver/pkg/config"
	"github.com/modelpack/model-csi-driver/pkg/logger"
	"github.com/pkg/errors"
)

type DiskQuotaChecker struct {
	cfg *config.Config

	// Without reservations, only what is already on disk counts.
	reservations *quotaReservations
	key          string
	written      func() int64
}

// quotaReservations tracks the space that running pulls passed the quota check
// for but have not written yet. Otherwise several pulls that only fit one at a
// time would all pass.
type quotaReservations struct {
	mutex   sync.Mutex
	nextSeq uint64
	pending map[string]quotaReservation
}

type quotaReservation struct {
	seq     uint64
	size    int64
	written func() int64
}

func newQuotaReservations() *quotaReservations {
	return &quotaReservations{pending: map[string]quotaReservation{}}
}

// reserve records size for key and returns the earlier reservations of others.
// Looking only at earlier ones lets checks run in parallel: of two pulls that
// start together the first one wins, instead of both blocking each other.
func (q *quotaReservations) reserve(key string, size int64, written func() int64) []quotaReservation {
	q.mutex.Lock()
	defer q.mutex.Unlock()

	seq := q.nextSeq
	if own, ok := q.pending[key]; ok {
		seq = own.seq
	} else {
		q.nextSeq++
	}
	q.pending[key] = quotaReservation{seq: seq, size: size, written: written}

	earlier := []quotaReservation{}
	for _, reservation := range q.pending {
		if reservation.seq < seq {
			earlier = append(earlier, reservation)
		}
	}
	return earlier
}

func (q *quotaReservations) release(key string) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	delete(q.pending, key)
}

func getUsedSize(path string) (int64, error) {
	var total int64 = 0
	inodes := make(map[uint64]bool)

	err := filepath.Walk(path, usedSizeWalker(path, inodes, &total))

	return total, err
}

func usedSizeWalker(root string, inodes map[uint64]bool, total *int64) filepath.WalkFunc {
	return func(fname string, info os.FileInfo, err error) error {
		if err != nil {
			// Other volumes get deleted while we walk. Skip what is gone,
			// otherwise an unrelated pull fails its quota check.
			if fname != root && os.IsNotExist(err) {
				return nil
			}
			return err
		}
		stat, ok := info.Sys().(*syscall.Stat_t)
		if !ok {
			return nil
		}
		inode := stat.Ino
		if info.Mode().IsRegular() || info.IsDir() {
			if exist := inodes[inode]; !exist {
				inodes[inode] = true
				*total += int64(stat.Blocks) * 512
			}
		} else if info.Mode()&os.ModeSymlink != 0 {
			*total += int64(stat.Blocks) * 512
		}

		return nil
	}
}

func NewDiskQuotaChecker(cfg *config.Config) *DiskQuotaChecker {
	return &DiskQuotaChecker{
		cfg: cfg,
	}
}

// newReservingDiskQuotaChecker returns a checker that also reserves the space
// under key, until the caller releases it. written returns how much of it is
// on disk by now.
func newReservingDiskQuotaChecker(cfg *config.Config, reservations *quotaReservations, key string, written func() int64) *DiskQuotaChecker {
	checker := NewDiskQuotaChecker(cfg)
	checker.reservations = reservations
	checker.key = key
	checker.written = written
	return checker
}

func humanizeBytes(size int64) string {
	if size >= 0 {
		return humanize.IBytes(uint64(size))
	}
	return fmt.Sprintf("-%s", humanize.IBytes(uint64(-size)))
}

// Check checks if there is enough disk quota to mount the model.
//
// If cfg.Features.CheckDiskQuota is enabled and the Mount request specifies checkDiskQuota = true:
// - When cfg.Features.DiskUsageLimit == 0: reject if available disk space < model size;
// - When cfg.Features.DiskUsageLimit > 0: reject if (cfg.Features.DiskUsageLimit - used space) < model size;
//
// Space reserved by other running pulls is not available in either case.
func (d *DiskQuotaChecker) Check(ctx context.Context, modelArtifact *ModelArtifact, excludeModelWeights bool, excludeFilePatterns []string) error {
	start := time.Now()
	modelSize, err := modelArtifact.GetSize(ctx, excludeModelWeights, excludeFilePatterns)
	if err != nil {
		return errors.Wrap(err, "get model size")
	}
	logger.WithContext(ctx).Infof("get model %s, size: %s, duration: %s", modelArtifact.Reference, humanizeBytes(modelSize), time.Since(start))

	// Before measuring the disk usage: what gets written in between is then
	// counted twice instead of not at all.
	reservedSize := int64(0)
	if d.reservations != nil {
		for _, reservation := range d.reservations.reserve(d.key, modelSize, d.written) {
			reservedSize += max(0, reservation.size-reservation.written())
		}
	}

	availSize := int64(0)

	if d.cfg.Get().Features.DiskUsageLimit > 0 {
		usedSize, err := getUsedSize(d.cfg.Get().RootDir)
		if err != nil {
			return errors.Wrap(err, "get root dir used size")
		}
		availSize = int64(d.cfg.Get().Features.DiskUsageLimit) - usedSize
	} else {
		var st syscall.Statfs_t
		if err := syscall.Statfs(d.cfg.Get().RootDir, &st); err != nil {
			return errors.Wrap(err, "stat root dir")
		}
		availSize = int64(st.Bavail) * int64(st.Bsize)
	}

	availSize -= reservedSize

	logger.WithContext(ctx).Infof(
		"root dir maximum limit size: %s, available: %s, reserved by other pulls: %s, model: %s",
		humanizeBytes(int64(d.cfg.Get().Features.DiskUsageLimit)), humanizeBytes(availSize), humanizeBytes(reservedSize), humanizeBytes(modelSize),
	)

	if modelSize > availSize {
		return errors.Wrapf(
			syscall.ENOSPC, "model image %s is %s, but only %s of disk quota is available",
			modelArtifact.Reference, humanizeBytes(modelSize), humanizeBytes(availSize),
		)
	}

	return nil
}
