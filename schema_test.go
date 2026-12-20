package jlite_test

import (
	"errors"
	"testing"

	"jlite"
	"jlite/internal/testkit"
)

func TestSchemaValidation(t *testing.T) {
	for name, change := range map[string]func(*jlite.Assignment){
		"store role":     func(a *jlite.Assignment) { a.Stores[0].Role = "table" },
		"store name":     func(a *jlite.Assignment) { a.Stores[0].Name = "Bad" },
		"duplicate":      func(a *jlite.Assignment) { a.Stores[1] = a.Stores[0] },
		"reserved table": func(a *jlite.Assignment) { a.Tables[0].Name = "jlite_users" },
		"column type":    func(a *jlite.Assignment) { a.Tables[0].Columns[1].Type = "json" },
		"key column":     func(a *jlite.Assignment) { a.Tables[0].PrimaryKey = []string{"missing"} },
		"no key":         func(a *jlite.Assignment) { a.Tables[0].PrimaryKey = nil },
		"duplicate col":  func(a *jlite.Assignment) { a.Tables[0].Columns[1].Name = "id" },
		"former name":    func(a *jlite.Assignment) { a.Tables[0].Columns[1].From = "nick" },
	} {
		c := testkit.SchemaConfig()
		change(&c.Namespaces[0])
		if err := c.Validate(); !errors.Is(err, jlite.ErrInvalidConfig) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := testkit.SchemaConfig().Validate(); err != nil {
		t.Fatal(err)
	}
}
