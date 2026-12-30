package e2eincrementalupgrade

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestGenerateUpgradeStepsCapsTrafficAtPendingCapacity(t *testing.T) {
	steps := generateUpgradeSteps(50, 75)
	var values []int32
	for _, step := range steps {
		values = append(values, step.expectedValue)
	}

	assert.Equal(t, []int32{
		75,     // Increase pending capacity.
		50, 50, // Shift traffic (pending, active).
		75, 25, // Cap the second shift at pending capacity.
		25,     // Reduce active capacity.
		100,    // Increase pending capacity for the final shift.
		100, 0, // Finish migrating traffic.
	}, values)
}
