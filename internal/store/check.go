package store

import (
	"strings"

	"github.com/tpyle/msql/internal/command"
)

// tokenKind classifies a lexical token of a SQL string.
type tokenKind uint8

const (
	tokIdent  tokenKind = iota // bare identifier or keyword, upper-cased
	tokString                  // quoted text, value without quotes, upper-cased
	tokPunct                   // single punctuation character
	tokOther                   // numbers, bracketed identifiers and anything else
)

type token struct {
	kind tokenKind
	text string
}

// tokenize splits SQL into the tokens relevant to Check. Comments are
// dropped. Double-quoted text is reported as a string because SQLite falls
// back to treating it as a string literal when no such identifier exists.
func tokenize(sql string) []token {
	var toks []token
	i, n := 0, len(sql)
	for i < n {
		c := sql[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f':
			i++
		case c == '-' && i+1 < n && sql[i+1] == '-':
			for i < n && sql[i] != '\n' {
				i++
			}
		case c == '/' && i+1 < n && sql[i+1] == '*':
			end := strings.Index(sql[i+2:], "*/")
			if end < 0 {
				i = n
			} else {
				i += end + 4
			}
		case c == '\'' || c == '"' || c == '`':
			var sb strings.Builder
			i++
			for i < n {
				if sql[i] == c {
					if i+1 < n && sql[i+1] == c {
						sb.WriteByte(c)
						i += 2
						continue
					}
					break
				}
				sb.WriteByte(sql[i])
				i++
			}
			i++
			if c == '`' {
				toks = append(toks, token{tokOther, ""})
			} else {
				toks = append(toks, token{tokString, strings.ToUpper(sb.String())})
			}
		case c == '[':
			end := strings.IndexByte(sql[i:], ']')
			if end < 0 {
				i = n
			} else {
				i += end + 1
			}
			toks = append(toks, token{tokOther, ""})
		case isIdentStart(c):
			start := i
			for i < n && isIdentPart(sql[i]) {
				i++
			}
			toks = append(toks, token{tokIdent, strings.ToUpper(sql[start:i])})
		case c >= '0' && c <= '9':
			for i < n && (isIdentPart(sql[i]) || sql[i] == '.') {
				i++
			}
			toks = append(toks, token{tokOther, ""})
		default:
			toks = append(toks, token{tokPunct, string(c)})
			i++
		}
	}
	return toks
}

func isIdentStart(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c >= 0x80
}

func isIdentPart(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9') || c == '$'
}

const txControlMsg = "transaction control statements are not allowed; use database/sql transactions"

var (
	randomFuncs  = map[string]bool{"RANDOM": true, "RANDOMBLOB": true}
	currentWords = map[string]bool{"CURRENT_TIME": true, "CURRENT_DATE": true, "CURRENT_TIMESTAMP": true}
	dateFuncs    = map[string]bool{
		"DATE": true, "TIME": true, "DATETIME": true, "JULIANDAY": true,
		"UNIXEPOCH": true, "STRFTIME": true, "TIMEDIFF": true,
	}
	// forbiddenLead lists statement keywords that cannot be replicated:
	// transaction control is owned by the replication layer, and the others
	// act on a single connection or on files outside the replicated database.
	forbiddenLead = map[string]string{
		"BEGIN":    txControlMsg,
		"COMMIT":   txControlMsg,
		"END":      txControlMsg,
		"ROLLBACK": txControlMsg,
		"ATTACH":   "ATTACH is not supported",
		"DETACH":   "DETACH is not supported",
		"VACUUM":   "VACUUM is not supported",
		"PRAGMA":   "PRAGMA is not supported in writes",
	}
)

// Check reports whether a write statement can be replicated safely. Because
// every replica executes the SQL text itself, the text must produce the same
// effect everywhere. Check returns an ErrNondeterministic error for
// constructs that evaluate differently per node (random values, the current
// time) and an ErrUnsupported error for statements that only affect a single
// connection. It returns nil when the statement is acceptable.
//
// The check is lexical and conservative: it does not parse SQL.
func Check(sql string) *command.Error {
	toks := tokenize(sql)
	if err := checkLead(toks); err != nil {
		return err
	}
	for i, t := range toks {
		if t.kind != tokIdent {
			continue
		}
		next := i+1 < len(toks) && toks[i+1].kind == tokPunct && toks[i+1].text == "("
		switch {
		case currentWords[t.text]:
			return nondeterministic(t.text)
		case randomFuncs[t.text] && next:
			return nondeterministic(t.text + "()")
		case dateFuncs[t.text] && next:
			argc, now := scanCall(toks[i+2:])
			if now || argc == 0 || (t.text == "STRFTIME" && argc == 1) {
				return nondeterministic(t.text + "() evaluated at the current time")
			}
		}
	}
	return nil
}

func nondeterministic(what string) *command.Error {
	return command.Errorf(command.ErrNondeterministic,
		"%s is not deterministic and cannot be replicated; compute the value in the application and pass it as a parameter", what)
}

// scanCall inspects the tokens following the opening parenthesis of a
// function call. It returns the number of top level arguments and whether a
// 'now' string appears anywhere inside the call.
func scanCall(toks []token) (argc int, now bool) {
	depth := 1
	seen := false
	for _, t := range toks {
		if t.kind == tokPunct {
			switch t.text {
			case "(":
				depth++
			case ")":
				depth--
				if depth == 0 {
					if seen {
						argc++
					}
					return argc, now
				}
			case ",":
				if depth == 1 {
					argc++
				}
				continue
			}
		}
		seen = true
		if t.kind == tokString && strings.TrimSpace(t.text) == "NOW" {
			now = true
		}
	}
	if seen {
		argc++
	}
	return argc, now
}

// checkLead validates the first keyword of every statement in the token
// stream. Trigger bodies are skipped since their statements are not executed
// when the trigger is created.
func checkLead(toks []token) *command.Error {
	i := 0
	for i < len(toks) {
		// Skip empty statements.
		if toks[i].kind == tokPunct && toks[i].text == ";" {
			i++
			continue
		}
		end := statementEnd(toks, i)
		if toks[i].kind == tokIdent {
			lead := toks[i].text
			if msg, bad := forbiddenLead[lead]; bad {
				savepointRollback := lead == "ROLLBACK" && hasIdent(toks[i+1:end], "TO")
				if !savepointRollback {
					return command.Errorf(command.ErrUnsupported, "%s", msg)
				}
			}
			if lead == "CREATE" && i+1 < end && toks[i+1].kind == tokIdent &&
				(toks[i+1].text == "TEMP" || toks[i+1].text == "TEMPORARY") {
				return command.Errorf(command.ErrUnsupported, "temporary objects are not supported")
			}
		}
		i = end + 1
	}
	return nil
}

func hasIdent(toks []token, word string) bool {
	for _, t := range toks {
		if t.kind == tokIdent && t.text == word {
			return true
		}
	}
	return false
}

// statementEnd returns the index of the semicolon terminating the statement
// that starts at index start, or len(toks) when it is unterminated. Trigger
// bodies contain semicolons, so a CREATE TRIGGER statement only ends after
// the END keyword closing its body.
func statementEnd(toks []token, start int) int {
	trigger := false
	if toks[start].kind == tokIdent && toks[start].text == "CREATE" {
		for j := start + 1; j < len(toks) && j <= start+3; j++ {
			if toks[j].kind == tokIdent && toks[j].text == "TRIGGER" {
				trigger = true
				break
			}
		}
	}
	caseDepth := 0
	inBody := false
	for j := start; j < len(toks); j++ {
		t := toks[j]
		if trigger && t.kind == tokIdent {
			switch t.text {
			case "BEGIN":
				inBody = true
			case "CASE":
				caseDepth++
			case "END":
				if caseDepth > 0 {
					caseDepth--
				} else {
					inBody = false
				}
			}
		}
		if t.kind == tokPunct && t.text == ";" && !inBody {
			return j
		}
	}
	return len(toks)
}
