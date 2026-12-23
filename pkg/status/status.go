package status

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/dustin/go-humanize"
	"github.com/opencontainers/go-digest"
	"github.com/pkg/errors"
	"go.opentelemetry.io/otel/trace"
)

type State = string

const (
	StatePullRunning   = "PULLING"
	StatePullSucceeded = "PULL_SUCCEEDED"
	StatePullFailed    = "PULL_FAILED"
	StatePullTimeout   = "PULL_TIMEOUT"
	StatePullCanceled  = "PULL_CANCELED"
	StateMounted       = "MOUNTED"
	StateUmounted      = "UMOUNTED"
)

type StatusManager struct {
	mutex sync.Mutex

	HookManager *HookManager
}

type ProgressItem struct {
	Digest    digest.Digest `json:"digest"`
	Path      string        `json:"path"`
	Size      int64         `json:"size"`
	StartedAt time.Time     `json:"started_at"`

	// Exact once finished, otherwise sampled from disk.
	DownloadedBytes int64 `json:"downloaded_bytes"`

	FinishedAt *time.Time `json:"finished_at,omitempty"`
	// Not an error: those marshal to "{}" and break unmarshaling on clients.
	Error string `json:"error,omitempty"`

	Span trace.Span `json:"-"`
}

type Progress struct {
	// Layer counts.
	Total    int `json:"total"`
	Finished int `json:"finished"`
	// 0 until the manifest is known.
	TotalBytes      int64          `json:"total_bytes"`
	DownloadedBytes int64          `json:"downloaded_bytes"`
	Items           []ProgressItem `json:"items"`
}

func (p *Progress) String() (string, error) {
	progressBytes, err := json.Marshal(p)
	if err != nil {
		return "", errors.Wrap(err, "marshal progress")
	}
	return string(progressBytes), nil
}

// Summary formats progress like "42% (4.2 GB / 10 GB, 3/7 layers)".
func (p *Progress) Summary() string {
	if p.TotalBytes <= 0 {
		if p.Total <= 0 {
			return "-"
		}
		return fmt.Sprintf("%d/%d layers", p.Finished, p.Total)
	}

	downloaded := min(p.DownloadedBytes, p.TotalBytes)
	percent := downloaded * 100 / p.TotalBytes

	return fmt.Sprintf(
		"%d%% (%s / %s, %d/%d layers)",
		percent, humanize.Bytes(uint64(downloaded)), humanize.Bytes(uint64(p.TotalBytes)), p.Finished, p.Total,
	)
}

type Status struct {
	VolumeName string   `json:"volume_name,omitempty"`
	MountID    string   `json:"mount_id,omitempty"`
	Reference  string   `json:"reference,omitempty"`
	State      State    `json:"state,omitempty"`
	Inline     bool     `json:"inline,omitempty"`
	Progress   Progress `json:"progress,omitempty"`
	// nil in files written by drivers that didn't record the filters, where a
	// partial model can't be told from a full one.
	Filters *Filters `json:"filters,omitempty"`
}

// Filters are the options that decide which files of a model get pulled.
type Filters struct {
	ExcludeModelWeights bool     `json:"exclude_model_weights"`
	ExcludeFilePatterns []string `json:"exclude_file_patterns,omitempty"`
}

// Equal reports whether both select the same files. Pattern order matters,
// the last match wins.
func (f Filters) Equal(other Filters) bool {
	return f.ExcludeModelWeights == other.ExcludeModelWeights &&
		slices.Equal(f.ExcludeFilePatterns, other.ExcludeFilePatterns)
}

// ErrUnsafePath is returned for paths a pod has redirected with a symlink.
var ErrUnsafePath = errors.New("unsafe path")

// CheckRealDirs fails with ErrUnsafePath if one of paths exists but is not a
// real directory. Dynamic volumes are visible inside the pod, which could
// otherwise plant a symlink and make the privileged driver write to or delete
// from anywhere on the node.
func CheckRealDirs(paths ...string) error {
	for _, path := range paths {
		info, err := os.Lstat(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return errors.Wrapf(err, "check directory: %s", path)
		}
		if !info.IsDir() {
			return errors.Wrapf(ErrUnsafePath, "%s is not a directory", path)
		}
	}
	return nil
}

func NewStatusManager() (*StatusManager, error) {
	return &StatusManager{
		HookManager: NewHookManager(),
	}, nil
}

// writeTemp writes status to a temporary file next to statusPath.
func writeTemp(statusPath string, status Status) (string, error) {
	volumeStatusDir := filepath.Dir(statusPath)
	// .../models/<mount id>/status.json belongs to a dynamic volume.
	if modelsDir := filepath.Dir(volumeStatusDir); filepath.Base(modelsDir) == "models" {
		if err := CheckRealDirs(modelsDir, volumeStatusDir); err != nil {
			return "", errors.Wrap(err, "check status dir")
		}
	}
	if err := os.MkdirAll(volumeStatusDir, 0755); err != nil {
		return "", errors.Wrap(err, "create status dir")
	}

	statusBytes, err := json.MarshalIndent(status, "", "  ")
	if err != nil {
		return "", errors.Wrap(err, "marshal status")
	}

	// With a predictable name, a pod could put a symlink there first.
	tmp, err := os.CreateTemp(volumeStatusDir, filepath.Base(statusPath)+".*.tmp")
	if err != nil {
		return "", errors.Wrap(err, "create temporary status file")
	}

	_, err = tmp.Write(statusBytes)
	if err == nil {
		// CreateTemp uses 0600, but model-csi-cli may not run as root.
		err = tmp.Chmod(0644)
	}
	// Losing the start of a pull is harmless, it is pulled again then. And
	// unpublish needs to see it quickly.
	if err == nil && status.State != StatePullRunning {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		_ = os.Remove(tmp.Name())
		return "", errors.Wrap(err, "write status file")
	}

	return tmp.Name(), nil
}

func (sm *StatusManager) get(statusPath string) (*Status, error) {
	statusBytes, err := os.ReadFile(statusPath)
	if err != nil {
		return nil, errors.Wrap(err, "read status file")
	}

	if strings.TrimSpace(string(statusBytes)) == "" {
		return nil, errors.Wrap(os.ErrNotExist, "status file is empty")
	}

	status := Status{}
	if err := json.Unmarshal(statusBytes, &status); err != nil {
		return nil, errors.Wrap(os.ErrNotExist, "unmarshal status file")
	}

	return &status, nil
}

func (sm *StatusManager) getWithLock(statusPath string) (*Status, error) {
	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	status, err := sm.get(statusPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, errors.Wrapf(os.ErrNotExist, "status not found: %s", statusPath)
		}
		return nil, errors.Wrapf(err, "get status: %s", statusPath)
	}

	return status, nil
}

func (sm *StatusManager) Set(statusPath string, newStatus Status) (*Status, error) {
	// Not under the lock: the fsync can take long on a busy disk, and the lock
	// is shared by all volumes.
	tmpPath, err := writeTemp(statusPath, newStatus)
	if err != nil {
		return nil, errors.Wrapf(err, "create new status: %s", statusPath)
	}

	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	// model-csi-cli reads this file from inside the pod, so swap it in with
	// a rename instead of truncating it in place.
	if err := os.Rename(tmpPath, statusPath); err != nil {
		_ = os.Remove(tmpPath)
		return nil, errors.Wrapf(err, "replace status file: %s", statusPath)
	}

	return &newStatus, nil
}

func (sm *StatusManager) Get(statusPath string) (*Status, error) {
	status, err := sm.getWithLock(statusPath)
	if err != nil {
		return nil, err
	}

	// Hooks only live in memory. Without one, the model was pulled before the
	// last restart and the file has its final progress.
	if progress, ok := sm.HookManager.LookupProgress(statusPath); ok {
		status.Progress = progress
	}

	return status, nil
}
