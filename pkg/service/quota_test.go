package service

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/agiledragon/gomonkey/v2"
	"github.com/modelpack/modctl/pkg/backend"
	modctlConfig "github.com/modelpack/modctl/pkg/config"
	"github.com/modelpack/model-csi-driver/pkg/config"
	"github.com/stretchr/testify/require"
)

// Block and directory sizes differ between filesystems, so ask stat instead
// of assuming ext4's 4096.
func diskUsage(t *testing.T, paths ...string) int64 {
	t.Helper()
	var total int64
	for _, path := range paths {
		var st syscall.Stat_t
		require.NoError(t, syscall.Lstat(path, &st))
		total += int64(st.Blocks) * 512
	}
	return total
}

func TestGetUsedSize(t *testing.T) {
	tmpDir := t.TempDir()
	counted := []string{tmpDir}
	requireUsedSize := func() {
		t.Helper()
		size, err := getUsedSize(tmpDir)
		require.NoError(t, err)
		require.Equal(t, diskUsage(t, counted...), size)
	}

	// Empty directory
	requireUsedSize()

	// Small file
	testFile := filepath.Join(tmpDir, "test.txt")
	require.NoError(t, os.WriteFile(testFile, []byte("test content"), 0644))
	counted = append(counted, testFile)
	requireUsedSize()

	// Subdirectory with a file
	subDir := filepath.Join(tmpDir, "subdir")
	require.NoError(t, os.Mkdir(subDir, 0755))
	subFile := filepath.Join(subDir, "subfile.txt")
	require.NoError(t, os.WriteFile(subFile, []byte("content in subdir"), 0644))
	counted = append(counted, subDir, subFile)
	requireUsedSize()

	// Symlink: counts itself, not its target
	symlinkPath := filepath.Join(tmpDir, "symlink")
	require.NoError(t, os.Symlink(testFile, symlinkPath))
	counted = append(counted, symlinkPath)
	requireUsedSize()

	// Non-existent path
	_, err := getUsedSize("/non/existent/path")
	require.Error(t, err)

	// Hard link: same inode, counted once
	require.NoError(t, os.Link(testFile, filepath.Join(tmpDir, "hardlink")))
	requireUsedSize()

	// Special files are ignored
	require.NoError(t, syscall.Mkfifo(filepath.Join(tmpDir, "special"), 0666))
	requireUsedSize()

	// Sparse file: only allocated blocks count
	holedFile := filepath.Join(tmpDir, "holedfile")
	f, err := os.Create(holedFile)
	require.NoError(t, err)
	require.NoError(t, f.Truncate(1024*1024))
	_, err = f.WriteAt([]byte("data at offset"), 512*1024)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	counted = append(counted, holedFile)
	requireUsedSize()

	// File with 3MiB + 1 byte
	largeFile := filepath.Join(tmpDir, "largefile")
	require.NoError(t, os.WriteFile(largeFile, make([]byte, 3*1024*1024+1), 0644))
	counted = append(counted, largeFile)
	requireUsedSize()

	size, err := getUsedSize(tmpDir)
	require.NoError(t, err)
	require.GreaterOrEqual(t, size, int64(3*1024*1024+1))
}

func TestUsedSizeWalker_SkipsVanishedEntries(t *testing.T) {
	var total int64
	walk := usedSizeWalker("/root", map[uint64]bool{}, &total)

	require.NoError(t, walk("/root/volumes/pvc-gone", nil, os.ErrNotExist))
	require.ErrorIs(t, walk("/root", nil, os.ErrNotExist), os.ErrNotExist)
	require.ErrorIs(t, walk("/root/volumes", nil, os.ErrPermission), os.ErrPermission)
	require.Zero(t, total)
}

func TestDiskQuotaChecker(t *testing.T) {
	// Create a temporary directory for testing
	tmpDir, err := os.MkdirTemp("", "quota-test-")
	require.NoError(t, err)
	defer func() { _ = os.RemoveAll(tmpDir) }()

	// Test case 1: Successful quota check with available space

	// The model size is 5MiB (3MiB + 2MiB - 3MiB deduplicated)
	ctx := context.Background()
	b, err := backend.New(filepath.Join(tmpDir, "modctl"))
	require.NoError(t, err)
	patch := gomonkey.ApplyMethod(b, "Inspect",
		func(backend.Backend, context.Context, string, *modctlConfig.Inspect) (interface{}, error) {
			return &backend.InspectedModelArtifact{
				Layers: []backend.InspectedModelArtifactLayer{
					{Digest: "sha256:layer1", Size: 3 * 1024 * 1024},
					{Digest: "sha256:layer2", Size: 2 * 1024 * 1024},
					{Digest: "sha256:layer1", Size: 3 * 1024 * 1024},
				},
			}, nil
		})
	defer patch.Reset()

	// The used size is 1MiB
	err = os.WriteFile(filepath.Join(tmpDir, "file-1"), make([]byte, 1*1024*1024), 0644)
	require.NoError(t, err)

	// The DiskUsageLimit is set to 7MiB
	cfg := config.NewWithRaw(&config.RawConfig{
		RootDir: tmpDir,
		Features: config.Features{
			CheckDiskQuota: true,
			DiskUsageLimit: 7 * 1024 * 1024,
		},
	})

	modelArtifact := NewModelArtifact(b, "test/model:latest", true)

	checker := NewDiskQuotaChecker(cfg)
	err = checker.Check(ctx, modelArtifact, false, nil)
	require.NoError(t, err)

	// Test case 2: Failed quota check with insufficient space

	// The used size is 8MiB
	err = os.WriteFile(filepath.Join(tmpDir, "file-2"), make([]byte, 7*1024*1024), 0644)
	require.NoError(t, err)
	err = checker.Check(ctx, modelArtifact, false, nil)
	require.True(t, errors.Is(err, syscall.ENOSPC))

	// Update the DiskUsageLimit to 13MiB + 4096KiB
	cfg.Get().Features.DiskUsageLimit = 13*1024*1024 + 4096
	err = checker.Check(ctx, modelArtifact, false, nil)
	require.NoError(t, err)

	// Test case 3: Check with DiskUsageLimit = 0 (use available disk space)

	// Update the DiskUsageLimit to 0MiB
	cfg.Get().Features.DiskUsageLimit = 0

	// Patch syscall.Statfs only once, a second patch of the same function
	// doesn't reliably take effect on arm64.
	var availMiB uint64 = 4
	patchStatfs := gomonkey.ApplyFunc(syscall.Statfs,
		func(path string, stat *syscall.Statfs_t) error {
			stat.Bavail = availMiB
			stat.Bsize = 1024 * 1024
			return nil
		})
	defer patchStatfs.Reset()

	err = checker.Check(ctx, modelArtifact, false, nil)
	require.True(t, errors.Is(err, syscall.ENOSPC))

	availMiB = 5
	err = checker.Check(ctx, modelArtifact, false, nil)
	require.NoError(t, err)
}
