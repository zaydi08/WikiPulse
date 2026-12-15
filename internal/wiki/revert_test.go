package wiki

import "testing"

// Summaries below are the real formats seen in the recorded stream.
func TestParseRevert(t *testing.T) {
	tests := []struct {
		comment  string
		revert   bool
		reverted string
		vandal   bool
	}{
		{"Undid revision [[Special:Diff/1391565248|1391565248]] by [[Special:Contributions/Trzyraa|Trzyraa]] ([[User talk:Trzyraa|talk]])", true, "Trzyraa", false},
		{"Undid revision [[Special:Diff/1391563555|1391563555]] by [[Special:Contributions/Gurkus Rai|Gurkus Rai]] ([[User talk:Gurkus Rai|talk]]), vandalism", true, "Gurkus Rai", true},
		{"[[WP:CVPI|Interceptor]]: Reverting disruptive content by [[Special:Contributions/~2026-65290-91|~2026-65290-91]]", true, "~2026-65290-91", true},
		{"Reverted edit by [[Special:Contribs/~2026-64613-32|~2026-64613-32]] ([[User talk:~2026-64613-32|talk]]) to last version by ~2026-50410-06", true, "~2026-64613-32", false},
		{"Rollback edit(s) by [[Special:Contributions/~2026-65213-17|~2026-65213-17]] ([[User_talk:~2026-65213-17|talk]]): [[WP:VANDAL|Vandalism]] [[w:en:WP:RW|(RW 16.1)]]", true, "~2026-65213-17", true},
		{"Reverting edit(s) by [[Special:Contributions/~2026-65168-01|~2026-65168-01]] ([[User_talk:~2026-65168-01|talk]]) to rev. 1367599151 by Zackmann08: non-constructive [[w:en:WP:RW|(RW 16.1)]]", true, "~2026-65168-01", true},
		{"Reverting possible vandalism by [[Special:Contribs/Ameer13211231|Ameer13211231]] to version by Augmented Seventh. Report False Positive?", true, "Ameer13211231", true},
		{"Restored revision 1391569914 by [[Special:Contributions/ClueBot NG|ClueBot NG]] ([[User talk:ClueBot NG|talk]])", true, "", false},
		// Not reverts:
		{"Fixing deprecated parameters restored in [[Template:Infobox person|Infobox person]]", false, "", false},
		{"/* Portraiture */ his/her -> their", false, "", false},
		{"partial revert of my own wording", false, "", false},
		{"", false, "", false},
	}
	for _, tc := range tests {
		got := ParseRevert(tc.comment)
		if got.IsRevert != tc.revert || got.RevertedUser != tc.reverted || got.Vandalism != tc.vandal {
			t.Errorf("ParseRevert(%.60q) = %+v, want revert=%v user=%q vandal=%v", tc.comment, got, tc.revert, tc.reverted, tc.vandal)
		}
	}
}

func TestIsUnregistered(t *testing.T) {
	for user, want := range map[string]bool{
		"~2026-65144-19": true, "192.168.0.1": true, "2001:db8::1": true,
		"Trzyraa": false, "ClueBot NG": false, "~notatemp": false,
	} {
		if got := IsUnregistered(user); got != want {
			t.Errorf("IsUnregistered(%q) = %v", user, got)
		}
	}
}
