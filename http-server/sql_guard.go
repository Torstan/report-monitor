package httpserver

import (
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"
)

// Offsets refer to unquoted @name tokens in the normalized statement.
// ClickHouse enforces read-only execution for the entire statement, including WITH and EXPLAIN.
type placeholder struct{ start, end int }

func readOnlyStatement(sql string) (string, []placeholder, error) {
	sql = strings.TrimSpace(sql)
	var params []placeholder
	if !utf8.ValidString(sql) {
		return "", nil, errors.New("sql must be valid UTF-8")
	}
	started, end := false, -1
	for i := 0; i < len(sql); {
		c := sql[i]
		switch {
		case strings.IndexByte(" \t\r\n\f\v", c) >= 0:
			i++
		case strings.HasPrefix(sql[i:], "--") || c == '#':
			next := strings.IndexByte(sql[i:], '\n')
			if next < 0 {
				i = len(sql)
			} else {
				i += next + 1
			}
		case strings.HasPrefix(sql[i:], "/*"):
			depth := 1
			for i += 2; i < len(sql) && depth > 0; {
				switch {
				case strings.HasPrefix(sql[i:], "/*"):
					depth++
					i += 2
				case strings.HasPrefix(sql[i:], "*/"):
					depth--
					i += 2
				default:
					i++
				}
			}
			if depth != 0 {
				return "", nil, errors.New("unterminated SQL comment")
			}
		case !started:
			first := i
			for i < len(sql) && isIdentifierByte(sql[i]) {
				i++
			}
			switch strings.ToUpper(sql[first:i]) {
			case "SELECT", "WITH", "SHOW", "DESCRIBE", "DESC", "EXISTS", "EXPLAIN":
				started = true
			default:
				return "", nil, errors.New("expected a read-only SQL statement")
			}
		case end >= 0:
			return "", nil, errors.New("only one SQL statement is allowed")
		case c == ';':
			end = i
			i++
		case c == '\'' || c == '"' || c == '`':
			next, err := skipQuotedSQL(sql, i)
			if err != nil {
				return "", nil, err
			}
			i = next
		case strings.HasPrefix(sql[i:], "@@"):
			i += 2 // ClickHouse also accepts MySQL-style system variables.
		case c == '@' && i+1 < len(sql) && isIdentifierByte(sql[i+1]):
			start := i
			for i++; i < len(sql) && isIdentifierByte(sql[i]); i++ {
			}
			params = append(params, placeholder{start, i})
		case c == '$':
			start := i
			for i++; i < len(sql) && isIdentifierByte(sql[i]); i++ {
			}
			if i < len(sql) && sql[i] == '$' {
				delim := sql[start : i+1]
				offset := strings.Index(sql[i+1:], delim)
				if offset < 0 {
					return "", nil, errors.New("unterminated SQL heredoc")
				}
				i += 1 + offset + len(delim)
			}
		default:
			i++
		}
	}
	if !started {
		return "", nil, errors.New("sql is required")
	}
	if end >= 0 {
		sql = sql[:end]
	}
	return strings.TrimSpace(sql), params, nil
}

func isIdentifierByte(c byte) bool {
	return c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_'
}

func skipQuotedSQL(sql string, start int) (int, error) {
	quote := sql[start]
	for i := start + 1; i < len(sql); i++ {
		switch sql[i] {
		case '\\':
			i++
		case quote:
			if i+1 < len(sql) && sql[i+1] == quote {
				i++
				continue
			}
			return i + 1, nil
		}
	}
	return 0, errors.New("unterminated SQL string or identifier")
}

func (q *QueryRequest) prepare() error {
	sql, placeholders, err := readOnlyStatement(q.SQL)
	if err != nil {
		return err
	}
	types := make(map[string]string, len(q.Params))
	for name, v := range q.Params {
		switch n := v.(type) {
		case string:
			types[name] = "String"
		case bool:
			types[name] = "Bool"
		case json.Number:
			if strings.ContainsAny(n.String(), ".eE") {
				q.Params[name], err = n.Float64()
				types[name] = "Float64"
			} else {
				q.Params[name], err = n.Int64()
				types[name] = "Int64"
			}
			if err != nil {
				return errors.New("query parameter exceeds numeric range")
			}
		default:
			return errors.New("query parameters must be strings, signed integers, floats or booleans")
		}
	}
	// Translate only unquoted placeholders. Named values travel in Native
	// query parameters, separately from statement text and JSON literals.
	var prepared strings.Builder
	bound := make(map[string]any, len(q.Params))
	pos := 0
	for _, p := range placeholders {
		name := sql[p.start+1 : p.end]
		value, ok := q.Params[name]
		if !ok {
			return errors.New("missing value for query parameter @" + name)
		}
		prepared.WriteString(sql[pos:p.start])
		prepared.WriteString("{" + name + ":" + types[name] + "}")
		bound[name] = value
		pos = p.end
	}
	prepared.WriteString(sql[pos:])
	q.SQL, q.Params = prepared.String(), bound
	return nil
}
