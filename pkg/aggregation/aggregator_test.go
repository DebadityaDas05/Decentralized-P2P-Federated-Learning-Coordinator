package aggregation

import (
	"math"
	"testing"
)

func TestFedAvg(t *testing.T) {
	base := []float32{1.0, 2.0, 3.0}
	updates := []LocalUpdate{
		{PeerID: "peer1", Weights: []float32{1.1, 2.1, 3.1}, NumSamples: 100},
		{PeerID: "peer2", Weights: []float32{1.2, 2.2, 3.2}, NumSamples: 200},
	}

	agg := &FedAvg{}
	result, err := agg.Aggregate(base, updates)
	if err != nil {
		t.Fatalf("aggregation failed: %v", err)
	}

	// Expected calculation (FedAvg weighted by samples):
	// Total samples = 300
	// Index 0: (1.1 * 100 + 1.2 * 200) / 300 = (110 + 240) / 300 = 350 / 300 = 1.1666...
	// Index 1: (2.1 * 100 + 2.2 * 200) / 300 = (210 + 440) / 300 = 650 / 300 = 2.1666...
	// Index 2: (3.1 * 100 + 3.2 * 200) / 300 = (310 + 640) / 300 = 950 / 300 = 3.1666...

	expected := []float32{1.1666667, 2.1666667, 3.1666667}
	for i, v := range result {
		if math.Abs(float64(v-expected[i])) > 1e-5 {
			t.Errorf("expected index %d to be %f, got %f", i, expected[i], v)
		}
	}
}

func TestCoordinateWiseMedian_PoisoningDefense(t *testing.T) {
	base := []float32{1.0, 1.0}
	updates := []LocalUpdate{
		{PeerID: "honest1", Weights: []float32{1.1, 1.2}, NumSamples: 100},
		{PeerID: "honest2", Weights: []float32{1.2, 1.1}, NumSamples: 100},
		{PeerID: "poisoner", Weights: []float32{1000.0, -1000.0}, NumSamples: 100}, // malicious extreme updates
	}

	medianAgg := &CoordinateWiseMedian{}
	fedAvgAgg := &FedAvg{}

	// 1. Check FedAvg (fails/skewed)
	fedAvgResult, err := fedAvgAgg.Aggregate(base, updates)
	if err != nil {
		t.Fatalf("FedAvg failed: %v", err)
	}
	// Index 0 expected with FedAvg: (1.1 + 1.2 + 1000) / 3 = 334.1 (heavily poisoned!)
	if fedAvgResult[0] > 10.0 {
		t.Logf("Confirmed: FedAvg is heavily skewed by poisoning: %f", fedAvgResult[0])
	} else {
		t.Errorf("FedAvg was expected to be skewed but got: %f", fedAvgResult[0])
	}

	// 2. Check Coordinate-wise Median (resists poisoning)
	medianResult, err := medianAgg.Aggregate(base, updates)
	if err != nil {
		t.Fatalf("Median failed: %v", err)
	}

	// For index 0: values are [1.1, 1.2, 1000.0]. Median is 1.2.
	// For index 1: values are [-1000.0, 1.1, 1.2]. Median is 1.1.
	expected := []float32{1.2, 1.1}
	for i, v := range medianResult {
		if math.Abs(float64(v-expected[i])) > 1e-5 {
			t.Errorf("Median aggregation failed: index %d expected %f, got %f", i, expected[i], v)
		}
	}
	t.Logf("Confirmed: Coordinate-wise Median successfully resisted poisoning: %v", medianResult)
}

func TestCosineAnomalyFilter(t *testing.T) {
	base := []float32{1.0, 1.0}
	updates := []LocalUpdate{
		{PeerID: "honest1", Weights: []float32{1.1, 1.1}, NumSamples: 100}, // delta = [0.1, 0.1]
		{PeerID: "honest2", Weights: []float32{1.2, 1.2}, NumSamples: 100}, // delta = [0.2, 0.2]
		{PeerID: "poisoner", Weights: []float32{0.5, 0.5}, NumSamples: 100}, // delta = [-0.5, -0.5] (opposite direction!)
	}

	// Filter with a threshold of 0.0. Opposite directions should have a negative cosine similarity (-1.0) and be rejected.
	agg := &CosineAnomalyFilter{Threshold: 0.0}
	result, err := agg.Aggregate(base, updates)
	if err != nil {
		t.Fatalf("Cosine filter failed: %v", err)
	}

	// Expected: poisoner is rejected.
	// Valid updates are honest1 [1.1, 1.1] and honest2 [1.2, 1.2].
	// FedAvg on these two: (1.1 + 1.2) / 2 = 1.15
	expected := []float32{1.15, 1.15}
	for i, v := range result {
		if math.Abs(float64(v-expected[i])) > 1e-5 {
			t.Errorf("Cosine filter aggregation failed: index %d expected %f, got %f", i, expected[i], v)
		}
	}
}
