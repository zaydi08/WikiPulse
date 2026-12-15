package wiki

import (
	"regexp"
	"strings"
)

// The recentchange stream doesn't say "this edit was a revert", so we read the
// edit summary. Every revert tool on English Wikipedia (Undo, Rollback, Twinkle,
// RedWarn, Interceptor, ClueBot NG, ...) writes a recognisable summary that links
// to the reverted editor's contributions. These patterns come from a real hour of
// the stream (see docs/decisions.md).

var (
	// "Undid revision 123 by X", "Reverted edits by X", "Reverting edit(s) by X",
	// "Rollback edit(s) by X", "Reverting possible vandalism by X", "rv ..." etc.
	revertRe = regexp.MustCompile(`(?i)\b(undid revision|undo|reverted|reverting|rollback|rolled back|rv|rvv|revert)\b`)
	// "restored revision 123 by X": X is the author being restored TO, not the one reverted.
	restoreRe = regexp.MustCompile(`(?i)\brestored? revision\b`)
	// First link to someone's contributions: [[Special:Contributions/X|...]] or [[Special:Contribs/X|...]]
	contribsRe = regexp.MustCompile(`\[\[Special:Contrib(?:ution)?s/([^|\]]+)`)
	// Words reviewers use when the reverted edit was bad-faith rather than a disagreement.
	vandalWordsRe = regexp.MustCompile(`(?i)vandal|disruptive|editing test|non-constructive|unconstructive|nonsense|spam|blanking|\brvv\b|gratuitous`)
	// Temporary accounts replaced IP addresses for logged-out editors: "~2026-65144-19".
	tempAccountRe = regexp.MustCompile(`^~\d{4}-\d+-\d+$`)
	ipRe          = regexp.MustCompile(`^(\d{1,3}(\.\d{1,3}){3}|[0-9a-fA-F:]+:[0-9a-fA-F:]+)$`)
)

// RevertInfo describes an edit that undoes someone else's edit.
type RevertInfo struct {
	IsRevert     bool
	RevertedUser string // "" when the summary doesn't name them
	Vandalism    bool   // the reverter called the edit vandalism/disruptive
}

// ParseRevert classifies an edit summary.
func ParseRevert(comment string) RevertInfo {
	if comment == "" {
		return RevertInfo{}
	}
	restore := restoreRe.MatchString(comment)
	if !restore && !revertRe.MatchString(comment) {
		return RevertInfo{}
	}
	info := RevertInfo{IsRevert: true, Vandalism: vandalWordsRe.MatchString(comment)}
	if !restore {
		if m := contribsRe.FindStringSubmatch(comment); m != nil {
			info.RevertedUser = strings.ReplaceAll(strings.TrimSpace(m[1]), "_", " ")
		}
	}
	// A summary that mentions "revert" without naming anyone (e.g. "partial revert of
	// my own change") is too ambiguous to count.
	if info.RevertedUser == "" && !restore && !strings.Contains(strings.ToLower(comment), "undid revision") {
		return RevertInfo{}
	}
	return info
}

// Revert parses this edit's summary.
func (rc RecentChange) Revert() RevertInfo {
	if rc.Type != "edit" {
		return RevertInfo{}
	}
	return ParseRevert(rc.Comment)
}

// IsUnregistered is true for logged-out editors: temporary accounts, or IP
// addresses on wikis that haven't switched to temporary accounts yet.
func IsUnregistered(user string) bool {
	return tempAccountRe.MatchString(user) || ipRe.MatchString(user)
}
