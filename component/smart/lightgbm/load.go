package lightgbm

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"

	"github.com/vernesong/leaves"
)

// LoadEnsemble loads a model file that may be damaged. The library trusts all indices
// in it: reading a wrong one panics, and a child that points back makes a prediction
// loop forever. The file is kept, so either would happen again after each restart.
func LoadEnsemble(path string) (model *leaves.Ensemble, err error) {
	defer func() {
		if r := recover(); r != nil {
			model, err = nil, fmt.Errorf("damaged model: %v", r)
		}
	}()
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	if err = checkTrees(file); err != nil {
		return nil, err
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	return leaves.LGEnsembleFromReader(bufio.NewReader(file), false)
}

// checkTrees makes sure that the inner nodes of each tree form a tree.
func checkTrees(r io.Reader) error {
	var (
		nodes       = -1 // inner nodes of the current tree, -1 outside of one
		left, right []int
		err         error
	)
	finish := func() error {
		defer func() { nodes, left, right = -1, nil, nil }()
		if nodes <= 0 { // not a tree, or a constant
			return nil
		}
		if len(left) != nodes || len(right) != nodes {
			return errors.New("damaged model: incomplete tree")
		}
		seen := make([]bool, nodes)
		for _, children := range [][]int{left, right} {
			for _, child := range children {
				switch {
				case child < 0:
					if ^child > nodes { // one more leaf than inner nodes
						return errors.New("damaged model: unknown leaf")
					}
				case child == 0 || child >= nodes || seen[child]:
					return errors.New("damaged model: nodes do not form a tree")
				default:
					seen[child] = true
				}
			}
		}
		return nil
	}

	reader := bufio.NewReader(r)
	for {
		line, readErr := reader.ReadBytes('\n')
		if readErr != nil && readErr != io.EOF {
			return readErr
		}
		key, value, _ := bytes.Cut(bytes.TrimSpace(line), []byte("="))
		switch string(key) {
		case "": // the end of a tree
			err = finish()
		case "num_leaves":
			var leafCount int
			if leafCount, err = strconv.Atoi(string(value)); err == nil {
				if leafCount < 1 || leafCount > 1<<20 {
					err = errors.New("damaged model: wrong number of leaves")
				}
				nodes = leafCount - 1
			}
		case "left_child":
			left, err = parseChildren(value)
		case "right_child":
			right, err = parseChildren(value)
		}
		if err != nil {
			return err
		}
		if readErr == io.EOF {
			return finish()
		}
	}
}

func parseChildren(value []byte) ([]int, error) {
	fields := bytes.Fields(value)
	children := make([]int, len(fields))
	for i, field := range fields {
		child, err := strconv.ParseInt(string(field), 10, 32)
		if err != nil {
			return nil, fmt.Errorf("damaged model: %w", err)
		}
		children[i] = int(child)
	}
	return children, nil
}
