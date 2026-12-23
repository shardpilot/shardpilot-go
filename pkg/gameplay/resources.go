package gameplay

import (
	"fmt"
	"math"
	"strings"
	"time"

	shardpilot "github.com/shardpilot/shardpilot-go"
	"github.com/shardpilot/shardpilot-go/internal/corehook"
)

const (
	eventEconomyTx         = "economy_tx"
	serverEconomySchemaVer = 2
	// 2^63 as float64; any whole number strictly below this converts losslessly
	// to int64 without overflowing.
	maxExactFloat64Int64Exclusive = 9223372036854775808.0
)

// ResourceOptions configures Client.Earn and Client.Spend.
type ResourceOptions struct {
	ItemType        string
	ItemID          string
	BalanceAfter    *float64
	Progression     *Progression
	ProgressionID   string
	Props           map[string]any
	AnonymousID     string
	SessionID       string
	SessionSequence int64
	EventID         string
	Timestamp       time.Time
}

// Earn emits a server-authoritative resource grant (direction "source") as
// economy_tx schema_version 2 immediately (never aggregated, no count field).
//
// Amount must be a whole number >= 1. For reasons "match_reward" and
// "tower_upgrade", a valid progression is required and its ID is sent in both
// progression_id and match_id; "shop_purchase" and all other reasons never
// carry match_id.
func (c *Client) Earn(player, resource string, amount float64, reason string, opts *ResourceOptions) error {
	return c.recordResource(shardpilot.EconomySource, player, resource, amount, reason, opts)
}

// Spend emits a server-authoritative resource spend (direction "sink") as
// economy_tx schema_version 2 immediately (never aggregated, no count field).
//
// Amount must be a whole number >= 1. For reasons "match_reward" and
// "tower_upgrade", a valid progression is required and its ID is sent in both
// progression_id and match_id; "shop_purchase" and all other reasons never
// carry match_id.
func (c *Client) Spend(player, resource string, amount float64, reason string, opts *ResourceOptions) error {
	return c.recordResource(shardpilot.EconomySink, player, resource, amount, reason, opts)
}

func isMatchScopedReason(reason string) bool {
	return reason == "match_reward" || reason == "tower_upgrade"
}

func (c *Client) recordResource(direction shardpilot.EconomyDirection, player, resource string, amount float64, reason string, opts *ResourceOptions) error {
	if err := c.requireBackendSource(eventEconomyTx); err != nil {
		return err
	}

	trimmedResource := strings.TrimSpace(resource)
	if !validStringLen(trimmedResource, maxStringRunes) {
		return fmt.Errorf("%w: resource must be 1..%d characters", ErrInvalidResource, maxStringRunes)
	}
	if math.IsNaN(amount) || math.IsInf(amount, 0) || amount < 1 || math.Trunc(amount) != amount || amount >= maxExactFloat64Int64Exclusive {
		return fmt.Errorf("%w: got %v", ErrInvalidAmount, amount)
	}
	trimmedReason := strings.TrimSpace(reason)
	if !validStringLen(trimmedReason, maxStringRunes) {
		return fmt.Errorf("%w: reason must be 1..%d characters", ErrInvalidReason, maxStringRunes)
	}

	var cfg ResourceOptions
	if opts != nil {
		cfg = *opts
	}

	if cfg.BalanceAfter != nil && (!isFiniteBounded(*cfg.BalanceAfter) || *cfg.BalanceAfter < 0) {
		return fmt.Errorf("%w: got %v", ErrInvalidBalanceAfter, *cfg.BalanceAfter)
	}
	itemType, err := validateOptionalString(cfg.ItemType, ErrInvalidItemType)
	if err != nil {
		return err
	}
	itemID, err := validateOptionalString(cfg.ItemID, ErrInvalidItemID)
	if err != nil {
		return err
	}

	var progID string
	var admission corehook.Admission
	if cfg.Progression != nil {
		if !cfg.Progression.Valid() {
			return fmt.Errorf("%w: progression handle is invalid", ErrInvalidProgression)
		}
		if cfg.Progression.emptied() {
			return shardpilot.ErrConsentDenied
		}
		if cfg.Progression.client.core == c.core {
			admission.After = &cfg.Progression.began
		}
		progID = cfg.Progression.ID()
	} else if cfg.ProgressionID != "" {
		trimmed := strings.TrimSpace(cfg.ProgressionID)
		if !isValidUUID(trimmed) {
			return fmt.Errorf("%w: progression_id %q is not a valid non-nil UUID", ErrInvalidProgression, cfg.ProgressionID)
		}
		progID = trimmed
	}

	matchScoped := isMatchScopedReason(trimmedReason)
	if matchScoped && progID == "" {
		return fmt.Errorf("%w: reason %q requires a progression", ErrInvalidProgression, trimmedReason)
	}
	if err := validateCustomProps(cfg.Props); err != nil {
		return err
	}

	props := copyProps(cfg.Props, 9)
	props["direction"] = string(direction)
	props["currency_type"] = trimmedResource
	props["amount"] = int64(amount)
	props["reason"] = trimmedReason
	delete(props, "count")

	if cfg.BalanceAfter != nil {
		props["balance_after"] = *cfg.BalanceAfter
	} else {
		delete(props, "balance_after")
	}
	if itemType != "" {
		props["item_type"] = itemType
	} else {
		delete(props, "item_type")
	}
	if itemID != "" {
		props["item_id"] = itemID
	} else {
		delete(props, "item_id")
	}
	if progID != "" {
		props["progression_id"] = progID
	} else {
		delete(props, "progression_id")
	}
	if matchScoped {
		props["match_id"] = progID
	} else {
		delete(props, "match_id")
	}

	version := serverEconomySchemaVer
	_, err = corehook.Enqueue(c.core, shardpilot.Event{
		ID:              cfg.EventID,
		Name:            eventEconomyTx,
		SchemaVersion:   &version,
		Timestamp:       cfg.Timestamp,
		UserID:          strings.TrimSpace(player),
		AnonymousID:     strings.TrimSpace(cfg.AnonymousID),
		SessionID:       strings.TrimSpace(cfg.SessionID),
		SessionSequence: cfg.SessionSequence,
		Props:           props,
	}, admission)
	return err
}
