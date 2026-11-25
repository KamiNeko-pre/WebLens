package connector

import (
	"context"
	"errors"
	"strings"

	"gorelay/internal/contract"
	"gorelay/internal/fetchgov"
	taskmodel "gorelay/internal/task"
	"gorm.io/gorm"
)

func (s *Service) AuthorizedAuthProfiles(ctx context.Context) []fetchgov.AuthProfileInfo {
	profiles := s.SafeClient.AuthProfileInfo()
	visible := profiles[:0]
	for _, profile := range profiles {
		if contract.AuthorizeProfile(ctx, profile.ID) == nil {
			visible = append(visible, profile)
		}
	}
	return visible
}

// AuthorizeSource enforces profile access for source-wide reads, which can
// include rows written by historical versions of the connector.
func (s *Service) AuthorizeSource(ctx context.Context, sourceID string) error {
	return authorizeSourceProfiles(s.DB.WithContext(ctx), ctx, strings.TrimSpace(sourceID), false)
}

func authorizeSourceProfiles(db *gorm.DB, ctx context.Context, sourceID string, allowNew bool) error {
	if _, limited := contract.CallerFromContext(ctx); !limited {
		return nil
	}
	var profiles []string
	if err := db.Model(&ConnectorVersion{}).Where("source_id = ?", sourceID).
		Distinct("COALESCE(auth_profile_ref, '')").Pluck("COALESCE(auth_profile_ref, '')", &profiles).Error; err != nil {
		return err
	}
	if len(profiles) == 0 && !allowNew {
		return contract.ErrForbidden
	}
	for _, profile := range profiles {
		if err := contract.AuthorizeProfile(ctx, profile); err != nil {
			return err
		}
	}
	return nil
}

// AuthorizeJob uses the immutable connector version selected when the job was created.
func (s *Service) AuthorizeJob(ctx context.Context, id uint64) error {
	if _, limited := contract.CallerFromContext(ctx); !limited {
		return nil
	}
	var row taskmodel.CrawlTask
	if err := s.DB.WithContext(ctx).Select("source_id", "connector_version").First(&row, id).Error; err != nil {
		return err
	}
	return s.authorizeJobVersion(ctx, row)
}

func (s *Service) authorizeJobVersion(ctx context.Context, job taskmodel.CrawlTask) error {
	if _, limited := contract.CallerFromContext(ctx); !limited {
		return nil
	}
	var version ConnectorVersion
	err := s.DB.WithContext(ctx).Select("auth_profile_ref").
		Take(&version, "source_id = ? AND version = ?", job.SourceID, job.ConnectorVersion).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return contract.ErrForbidden
	}
	if err != nil {
		return err
	}
	return contract.AuthorizeProfile(ctx, version.AuthProfileRef)
}
