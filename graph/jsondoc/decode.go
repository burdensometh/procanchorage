// Package jsondoc reads versioned documents with an unambiguous JSON object
// layout. It preserves standard decoder behavior for typed field values.
package jsondoc

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

const maxDepth = 32

type DuplicateKey struct {
	Object string
	Key    string
}

func (err *DuplicateKey) Error() string {
	return fmt.Sprintf("duplicate field %q in %s", err.Key, err.Object)
}

func Decode(reader io.Reader, limit int64, output any) error {
	raw, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if err != nil {
		return err
	}
	if int64(len(raw)) > limit {
		return fmt.Errorf("JSON document exceeds %d bytes", limit)
	}
	if err := checkDocument(raw); err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	return decoder.Decode(output)
}

func checkDocument(raw []byte) error {
	scanner := json.NewDecoder(bytes.NewReader(raw))
	scanner.UseNumber()
	token, err := scanner.Token()
	if err != nil {
		return err
	}
	if token != json.Delim('{') {
		return errors.New("expected a single JSON object")
	}
	if err := checkObject(scanner, "$", 1); err != nil {
		return err
	}
	if _, err := scanner.Token(); err != io.EOF {
		return errors.New("unexpected data after JSON object")
	}
	return nil
}

func checkObject(scanner *json.Decoder, path string, depth int) error {
	fields := make(map[string]bool)
	for scanner.More() {
		token, err := scanner.Token()
		if err != nil {
			return err
		}
		key, ok := token.(string)
		if !ok {
			return fmt.Errorf("object %s lacks a field name", path)
		}
		if fields[key] {
			return &DuplicateKey{Object: path, Key: key}
		}
		fields[key] = true
		if err := checkValue(scanner, fieldPath(path, key), depth+1); err != nil {
			return err
		}
	}
	return endOf(scanner, '}')
}

func checkArray(scanner *json.Decoder, path string, depth int) error {
	for index := 0; scanner.More(); index++ {
		item := path + "[" + strconv.Itoa(index) + "]"
		if err := checkValue(scanner, item, depth+1); err != nil {
			return err
		}
	}
	return endOf(scanner, ']')
}

func checkValue(scanner *json.Decoder, path string, depth int) error {
	if depth > maxDepth {
		return fmt.Errorf("JSON nesting exceeds %d levels at %s", maxDepth, path)
	}
	token, err := scanner.Token()
	if err != nil {
		return err
	}
	if delimiter, ok := token.(json.Delim); ok {
		switch delimiter {
		case '{':
			return checkObject(scanner, path, depth)
		case '[':
			return checkArray(scanner, path, depth)
		default:
			return fmt.Errorf("unexpected delimiter at %s", path)
		}
	}
	return nil
}

func endOf(scanner *json.Decoder, delimiter json.Delim) error {
	token, err := scanner.Token()
	if err != nil {
		return err
	}
	if token != delimiter {
		return fmt.Errorf("expected closing delimiter %c", delimiter)
	}
	return nil
}

func fieldPath(path, key string) string {
	if key != "" && !strings.ContainsAny(key, ".[] \t\r\n\\\"") {
		return path + "." + key
	}
	return path + "[" + strconv.Quote(key) + "]"
}
