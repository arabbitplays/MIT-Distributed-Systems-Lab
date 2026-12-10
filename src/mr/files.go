package mr

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
)

func loadFileAsString(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read file %q: %w", path, err)
	}
	return string(data), nil
}

func loadLines(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open file %q: %w", path, err)
	}
	defer f.Close()

	var lines []string
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		lines = append(lines, scanner.Text())
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan file %q: %w", path, err)
	}

	return lines, nil
}

func loadJSONFile[T any](path string) (T, error) {
	var out T

	data, err := os.ReadFile(path)
	if err != nil {
		return out, fmt.Errorf("read json file %q: %w", path, err)
	}

	if err := json.Unmarshal(data, &out); err != nil {
		return out, fmt.Errorf("unmarshal json from %q: %w", path, err)
	}

	return out, nil
}

func writeLines(path string, lines []string) error {
	f, err := os.Create(path) // Creates if missing, truncates if existing
	if err != nil {
		return fmt.Errorf("create file: %w", err)
	}

	bw := bufio.NewWriter(f)
	for _, line := range lines {
		if i, err := fmt.Fprintf(bw, "%s\n", line); err != nil {
			_ = f.Close()
			return fmt.Errorf("write line %d: %w", i, err)
		}
	}

	if err := bw.Flush(); err != nil {
		_ = f.Close()
		return fmt.Errorf("flush file: %w", err)
	}

	if err := f.Close(); err != nil {
		return fmt.Errorf("close file: %w", err)
	}

	return nil
}

func writeJSONFile(path string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal json: %w", err)
	}
	data = append(data, '\n')

	if err := os.WriteFile(path, data, 0o600); err != nil {
		return fmt.Errorf("write json file %q: %w", path, err)
	}
	return nil
}

func deleteFile(path string) error {
	if err := os.Remove(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil // Already absent
		}
		return fmt.Errorf("remove file %q: %w", path, err)
	}
	return nil
}
