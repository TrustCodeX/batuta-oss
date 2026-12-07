package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"os"
	"reflect"
)

func storageCommand(command string) error {
	dsn := os.Getenv("BATUTA_DATABASE_URL")
	switch command {
	case "import-postgres":
		path := os.Getenv("BATUTA_IMPORT_SNAPSHOT")
		if dsn == "" || path == "" {
			return errors.New("configure BATUTA_DATABASE_URL e BATUTA_IMPORT_SNAPSHOT")
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		expected, err := decodeState(raw)
		if err != nil {
			return err
		}
		store, err := openPostgres(dsn, "")
		if err != nil {
			return err
		}
		defer store.close()
		if store.pg.revision == 0 {
			if err := store.initializePostgres(path); err != nil {
				return err
			}
		}
		snapshot, err := store.postgresSnapshot()
		if err != nil {
			return err
		}
		before, err := json.Marshal(expected)
		if err != nil {
			return err
		}
		after, err := json.Marshal(snapshot)
		if err != nil {
			return err
		}
		beforeState, err := canonicalJSON(before)
		if err != nil {
			return err
		}
		afterState, err := canonicalJSON(after)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(beforeState, afterState) {
			return errors.New("o estado reconstituído no PostgreSQL diverge do snapshot")
		}
		if err := store.verifyImportedPayloads(path); err != nil {
			return err
		}
		fmt.Printf("PostgreSQL validado. Workflows: %d. Execuções: %d. Projetos: %d.\n",
			len(expected.Definitions), len(expected.Runs), len(expected.Projects))
		return nil
	case "backup-state":
		if dsn == "" {
			data, err := os.ReadFile(setting("BATUTA_DB", "data/batuta.json"))
			if err != nil {
				return err
			}
			_, err = os.Stdout.Write(data)
			return err
		}
		if os.Getenv("BATUTA_IMPORT_SNAPSHOT") != "" {
			return errors.New("remova BATUTA_IMPORT_SNAPSHOT antes de exportar")
		}
		store, err := openPostgres(dsn, "")
		if err != nil {
			return err
		}
		defer store.close()
		snapshot, err := store.postgresSnapshot()
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(snapshot)
	default:
		return errors.New("comando desconhecido")
	}
}

// jsonb may normalize object order and numeric notation. Preserve exact numeric
// values while comparing the decoded trees, including raw Conductor definitions.
func canonicalJSON(data []byte) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	return exactNumbers(value), nil
}

func exactNumbers(value any) any {
	switch item := value.(type) {
	case json.Number:
		number, ok := new(big.Rat).SetString(item.String())
		if ok {
			return json.Number(number.RatString())
		}
	case []any:
		for i, child := range item {
			item[i] = exactNumbers(child)
		}
	case Object:
		for key, child := range item {
			item[key] = exactNumbers(child)
		}
	}
	return value
}
