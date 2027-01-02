package policies

import (
	"context"
	"testing"

	"github.com/go-openapi/testify/v2/require"

	backupInternal "getarcane.dev/arcane/v3/internal/backup"
	"getarcane.dev/arcane/v3/internal/database"
	databaseTesting "getarcane.dev/arcane/v3/internal/database/testing"
	"getarcane.dev/arcane/v3/pkg/envcontext"
	"getarcane.dev/types/v3"
)

func TestProjectRetentionUsesCurrentS3Setting(t *testing.T) {
	db := databaseTesting.New(t)
	policy := database.BackupPolicy{
		ID:             "policy",
		SubjectKind:    backupInternal.PolicyProject,
		SubjectID:      "project",
		RetentionCount: 2,
		LocalEnabled:   true,
		S3Enabled:      true,
	}
	require.NoError(t, db.SaveBackupPolicy(t.Context(), database.SaveBackupPolicyParams(policy)))

	var remote []bool
	svc := NewService(Dependencies{
		Policies: backupInternal.NewPolicies(db),
		Expire: func(_ context.Context, _ string, _ int, includeRemote bool) error {
			remote = append(remote, includeRemote)
			return nil
		},
	})

	svc.retainPolicy(t.Context(), &policy, "project", "series", false)
	withoutS3 := policy
	withoutS3.S3Enabled = false
	require.NoError(t, db.SaveBackupPolicy(t.Context(), database.SaveBackupPolicyParams(withoutS3)))
	svc.retainPolicy(t.Context(), &policy, "project", "series", false)
	require.Equal(t, []bool{true, false}, remote)

	remote = nil
	svc.retainPolicy(t.Context(), &policy, "project", "series", true)
	svc.retainPolicy(t.Context(), &withoutS3, "project", "series", true)
	require.Equal(t, []bool{true, false}, remote)
}

func TestProjectPolicySavedFromDockerHostKeepsEnvironmentOwnership(t *testing.T) {
	db := databaseTesting.New(t)
	policiesStore := backupInternal.NewPolicies(db)
	dhCtx := envcontext.WithTarget(t.Context(), envcontext.Target{
		EnvironmentID: "dh-1",
		DockerHost:    "tcp://10.0.0.10:2375",
	})

	var scheduled *database.BackupPolicy
	err := policiesStore.Reconcile(dhCtx, backupInternal.PolicyReconciliation[types.UpdateBackupPolicy]{
		Kind:      backupInternal.PolicyProject,
		SubjectID: "proj-1",
		Domain:    "project",
		Fields:    func(u types.UpdateBackupPolicy) types.UpdateBackupPolicy { return u },
		Build: func(_ context.Context, p *database.BackupPolicy, u types.UpdateBackupPolicy) error {
			p.Enabled = u.Enabled
			p.Schedule = u.Schedule
			p.LocalEnabled = u.LocalEnabled
			return nil
		},
		Unregister: func(context.Context, string) {},
		Reschedule: func(_ context.Context, p *database.BackupPolicy) { scheduled = p },
	}, []types.UpdateBackupPolicy{{
		Enabled:      true,
		Schedule:     "0 3 * * *",
		LocalEnabled: true,
	}})
	require.NoError(t, err)
	require.NotNil(t, scheduled)
	require.Equal(t, "dh-1", scheduled.EnvironmentID)

	listed, err := policiesStore.List(t.Context(), backupInternal.PolicyProject, "proj-1")
	require.NoError(t, err)
	require.Len(t, listed, 1)
	require.Equal(t, "dh-1", listed[0].EnvironmentID)
}
