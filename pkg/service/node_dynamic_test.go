package service

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agiledragon/gomonkey/v2"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/modelpack/model-csi-driver/pkg/mounter"
	modelStatus "github.com/modelpack/model-csi-driver/pkg/status"
	pkgerrors "github.com/pkg/errors"
	"github.com/stretchr/testify/require"
)

func newGatedNodeService(t *testing.T) (*Service, *gatedPuller) {
	t.Helper()
	worker, p := newGatedWorker(t, nil)
	svc := &Service{cfg: worker.cfg, sm: worker.sm, worker: worker}
	svc.DynamicServerManager = NewDynamicServerManager(worker.cfg, svc)
	return svc, p
}

// recordMounts replaces the mount helpers and returns the commands they got.
// failOn makes a mount fail if its command contains it.
func recordMounts(t *testing.T, failOn string) *[]string {
	t.Helper()
	// Without real mounts, files stay behind in the staging dir.
	t.Setenv("TMPDIR", t.TempDir())
	calls := &[]string{}
	patches := gomonkey.ApplyFunc(mounter.Mount, func(ctx context.Context, builder mounter.Builder) error {
		cmd, err := builder.Build()
		if err != nil {
			return err
		}
		*calls = append(*calls, cmd.String())
		if failOn != "" && strings.Contains(cmd.String(), failOn) {
			return pkgerrors.New("mount failed")
		}
		return nil
	})
	patches.ApplyFunc(mounter.UMount, func(ctx context.Context, mountPoint string, lazy bool) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		*calls = append(*calls, "umount "+mountPoint)
		return nil
	})
	t.Cleanup(patches.Reset)
	return calls
}

func TestNodePublishVolumeDynamic_MountsReadOnly(t *testing.T) {
	svc, _ := newNodeService(t)
	calls := recordMounts(t, "")
	target := t.TempDir()

	_, err := svc.nodePublishVolumeDynamicForRootMount(context.Background(), "csi-ro", target)
	require.NoError(t, err)
	defer func() {
		_ = svc.DynamicServerManager.CloseServer(context.Background(), svc.cfg.Get().GetCSISockPathForDynamic("csi-ro"))
	}()
	volumeDir := svc.cfg.Get().GetVolumeDir("csi-ro")
	wants := []string{
		"tmpfs",
		"--make-private",
		"--bind|" + filepath.Join(volumeDir, "models"), "remount,bind,ro",
		"--bind|" + filepath.Join(volumeDir, "csi"), "remount,bind,ro",
		"remount,ro",
		"--rbind",
		"umount ",
	}
	require.Len(t, *calls, len(wants))
	for i, want := range wants {
		require.Contains(t, (*calls)[i], want)
		// A remount of the target would not reach the host.
		require.Equal(t, want == "--rbind", strings.Contains((*calls)[i], target))
	}
}

func TestNodePublishVolumeDynamic_FailedMountIsCleanedUp(t *testing.T) {
	// The keys must not contain the values, they are part of the temp paths.
	for name, failOn := range map[string]string{
		"tmpfs": "size=", "private": "--make-private", "dir": "--bind", "dir flags": "remount,bind,ro", "root flags": "remount,ro", "target": "--rbind",
	} {
		t.Run(name, func(t *testing.T) {
			svc, _ := newNodeService(t)
			calls := recordMounts(t, failOn)

			// The unmount has to work even if the request is what ended.
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			_, err := svc.nodePublishVolumeDynamicForRootMount(ctx, "csi-ro", t.TempDir())
			require.Error(t, err)
			defer func() {
				_ = svc.DynamicServerManager.CloseServer(context.Background(), svc.cfg.Get().GetCSISockPathForDynamic("csi-ro"))
			}()
			last := len(*calls) - 1
			if name == "tmpfs" {
				require.Zero(t, last, "nothing to unmount")
				return
			}
			require.Contains(t, (*calls)[last], "umount ")
			require.Contains(t, (*calls)[last-1], failOn, "nothing may be mounted after a failure")
		})
	}
}

func TestNodePublishVolumeDynamic_InvalidVolumeDir(t *testing.T) {
	svc, _ := newNodeService(t)
	recordMounts(t, "")
	volumeDir := svc.cfg.Get().GetVolumeDir("csi-file")
	require.NoError(t, os.MkdirAll(filepath.Dir(volumeDir), 0755))
	require.NoError(t, os.WriteFile(volumeDir, nil, 0644))

	_, err := svc.nodePublishVolumeDynamicForRootMount(context.Background(), "csi-file", t.TempDir())
	require.ErrorContains(t, err, "create source models dir")
	require.Error(t, mountDynamicVolume(context.Background(), volumeDir, t.TempDir()))
	require.Error(t, svc.worker.DeleteVolumeMounts(context.Background(), "csi-file"))
}

// The external endpoint's requests are not canceled by closing csi.sock.
func TestNodeUnPublishVolumeDynamic_StopsExternalPulls(t *testing.T) {
	svc, p := newGatedNodeService(t)
	calls := recordMounts(t, "")
	volumeName := "csi-unpublish-pull"
	volumeDir := svc.cfg.Get().GetVolumeDir(volumeName)
	require.NoError(t, os.MkdirAll(svc.cfg.Get().GetCSISockDirForDynamic(volumeName), 0755))

	pullErrs := make(chan error, 2)
	for _, mountID := range []string{"m1", "m2"} {
		go func() {
			_, err := svc.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
				Name: volumeName,
				Parameters: map[string]string{
					svc.cfg.Get().ParameterKeyType():      "image",
					svc.cfg.Get().ParameterKeyReference(): "test/model:latest",
					svc.cfg.Get().ParameterKeyMountID():   mountID,
				},
			})
			pullErrs <- err
		}()
	}
	require.Eventually(t, func() bool { return p.pulls.Load() == 2 }, 5*time.Second, time.Millisecond)

	_, err := svc.nodeUnPublishVolumeDynamic(context.Background(), volumeName, t.TempDir(), false)
	require.NoError(t, err)
	require.True(t, p.canceled.Load())
	require.Error(t, <-pullErrs)
	require.Error(t, <-pullErrs)
	require.NoDirExists(t, volumeDir)
	require.Empty(t, *calls, "csi dir is on the same device, nothing to unmount")
}

func TestNodeUnPublishVolumeDynamic_ClosesServerWithoutCSIDir(t *testing.T) {
	svc, _ := newNodeService(t)
	calls := recordMounts(t, "")
	volumeName := "csi-no-csi-dir"
	sockPath := svc.cfg.Get().GetCSISockPathForDynamic(volumeName)
	_, err := svc.DynamicServerManager.CreateServer(context.Background(), sockPath, volumeName)
	require.NoError(t, err)
	require.NoError(t, os.RemoveAll(filepath.Dir(sockPath)))

	_, err = svc.nodeUnPublishVolumeDynamic(context.Background(), volumeName, t.TempDir(), false)
	require.NoError(t, err)
	require.Empty(t, svc.DynamicServerManager.servers)
	require.Empty(t, *calls)
}

func TestDeleteVolumeMounts_CancelsPullWithoutDir(t *testing.T) {
	svc, _ := newNodeService(t)
	worker := svc.worker
	var canceled atomic.Bool
	_, contextKey := pullKeys("csi-vol", "m1")
	cancel := context.CancelFunc(func() {
		canceled.Store(true)
		worker.contextMap.Set(contextKey, nil)
	})
	worker.contextMap.Set(contextKey, &cancel)
	other := context.CancelFunc(func() { t.Error("canceled a pull of another volume") })
	_, otherKey := pullKeys("csi-vol-2", "m1")
	worker.contextMap.Set(otherKey, &other)

	require.NoError(t, worker.DeleteVolumeMounts(context.Background(), "csi-vol"))
	require.True(t, canceled.Load())
}

func TestDeleteVolumeMounts_DoesNotFollowSymlink(t *testing.T) {
	svc, tmpDir := newNodeService(t)
	victim := filepath.Join(tmpDir, "victim", "m1")
	require.NoError(t, os.MkdirAll(victim, 0755))
	volumeDir := svc.cfg.Get().GetVolumeDir("csi-vol")
	_, err := svc.sm.Set(filepath.Join(volumeDir, "status.json"), modelStatus.Status{VolumeName: "csi-vol"})
	require.NoError(t, err)
	require.NoError(t, os.Symlink(filepath.Dir(victim), filepath.Join(volumeDir, "models")))

	require.NoError(t, svc.worker.DeleteVolumeMounts(context.Background(), "csi-vol"))
	require.DirExists(t, victim)
}

// Pods could write to volumes mounted by older driver versions.
func TestNodeUnPublishVolumeDynamic_RemovesPlantedEntries(t *testing.T) {
	svc, tmpDir := newNodeService(t)
	recordMounts(t, "")
	victim := filepath.Join(tmpDir, "victim")
	require.NoError(t, os.MkdirAll(filepath.Join(victim, "model"), 0755))
	modelsDir := svc.cfg.Get().GetModelsDirForDynamic("csi-vol")
	require.NoError(t, os.MkdirAll(modelsDir, 0755))
	require.NoError(t, os.Symlink(victim, filepath.Join(modelsDir, "link")))
	require.NoError(t, os.WriteFile(filepath.Join(modelsDir, "notes.txt"), nil, 0644))

	_, err := svc.nodeUnPublishVolumeDynamic(context.Background(), "csi-vol", t.TempDir(), false)
	require.NoError(t, err)
	require.NoDirExists(t, svc.cfg.Get().GetVolumeDir("csi-vol"))
	require.DirExists(t, filepath.Join(victim, "model"))
}
