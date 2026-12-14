package model

import "github.com/carolsimone/continuo/pkg/validationresult"

// TableAnswer is whether production holds one table, as the login of the
// project whose table check Job asked saw it.
type TableAnswer struct {
	Schema  string
	Name    string
	Present bool
}

// ReadTableAnswers reads block, the result block a table check Job's main
// container printed (the text between the markers), and returns its answer
// for each table, in the order asked; nil when block is empty, holds no
// tables_exist block, or lists no table (a lookup that failed).
func ReadTableAnswers(block string) []TableAnswer {
	if block == "" {
		return nil
	}
	p, err := validationresult.ParseTablesExist([]byte(block))
	if err != nil || len(p.Tables) == 0 {
		return nil
	}
	out := make([]TableAnswer, len(p.Tables))
	for i, t := range p.Tables {
		out[i] = TableAnswer(t)
	}
	return out
}
