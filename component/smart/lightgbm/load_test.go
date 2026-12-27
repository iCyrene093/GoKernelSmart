package lightgbm

import (
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testModel = `tree
version=v4
num_class=1
num_tree_per_iteration=1
label_index=0
max_feature_idx=3
objective=regression
feature_names=a b c d
feature_infos=none none none none
tree_sizes=300 300

Tree=0
num_leaves=4
num_cat=0
split_feature=0 1 2
split_gain=1 1 1
threshold=0.5 1.5 2.5
decision_type=2 2 2
left_child=1 -1 -3
right_child=2 -2 -4
leaf_value=0.1 0.2 0.3 0.4
shrinkage=1

Tree=1
num_leaves=3
num_cat=1
split_feature=3 0
split_gain=1 1
threshold=0 0.25
decision_type=1 2
left_child=1 -1
right_child=-2 -3
leaf_value=0.5 0.6 0.7
cat_boundaries=0 2
cat_threshold=5 9
shrinkage=1

end of trees

[transforms]
transform=true
[order]
[/order]
[/transforms]
`

func predict(t *testing.T, content string) error {
	path := filepath.Join(t.TempDir(), "Model.bin")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	_, _ = LoadTransformsFromModel(path)
	model, err := LoadEnsemble(path)
	if err != nil {
		return err
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = recover() }() // as PredictWeight does
		for i := 0; i < 16; i++ {
			model.PredictSingle([]float64{float64(i & 1), float64(i & 2), float64(i & 4), float64(i & 8)}, 0)
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("prediction does not end:\n%s", content)
	}
	return nil
}

func TestLoadEnsemble(t *testing.T) {
	assert.NoError(t, predict(t, testModel))
	for _, damaged := range []string{
		strings.Replace(testModel, "left_child=1 -1 -3", "left_child=1 -1 1", 1),
		strings.Replace(testModel, "left_child=1 -1 -3", "left_child=1 -1 0", 1),
		strings.Replace(testModel, "left_child=1 -1 -3", "left_child=1 -1 9", 1),
		strings.Replace(testModel, "left_child=1 -1 -3", "left_child=1 -1", 1),
		strings.Replace(testModel, "num_leaves=4", "num_leaves=99999999999999", 1),
		strings.Replace(testModel, "threshold=0.5 1.5 2.5", "threshold=0.5", 1),
		strings.Replace(testModel, "cat_boundaries=0 2", "cat_boundaries=0 9", 1),
		testModel[:strings.Index(testModel, "Tree=1")+40],
	} {
		assert.Error(t, predict(t, damaged))
	}

	chars := "0123456789-= \n[]/."
	for i := 0; i < 2000; i++ {
		content := []byte(testModel)
		for n := rand.Intn(3); n >= 0; n-- {
			content[rand.Intn(len(content))] = chars[rand.Intn(len(chars))]
		}
		if i%4 == 0 {
			content = content[:rand.Intn(len(content))]
		}
		_ = predict(t, string(content))
	}
}
