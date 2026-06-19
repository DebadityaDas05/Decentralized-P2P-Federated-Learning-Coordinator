package aggregation

import (
	"errors"
	"math"
	"sort"
)

// LocalUpdate represents a model weight update submitted by a peer.
type LocalUpdate struct {
	PeerID     string
	Weights    []float32
	NumSamples int64
}

// Aggregator defines the interface for aggregating local updates into a new global model.
type Aggregator interface {
	Aggregate(baseWeights []float32, updates []LocalUpdate) ([]float32, error)
}

// FedAvg implements standard Federated Averaging.
// Weights are averaged and scaled by the number of training samples.
type FedAvg struct{}

func (f *FedAvg) Aggregate(baseWeights []float32, updates []LocalUpdate) ([]float32, error) {
	if len(updates) == 0 {
		return nil, errors.New("no updates to aggregate")
	}

	numParams := len(baseWeights)
	for i, u := range updates {
		if len(u.Weights) != numParams {
			return nil, errors.New("update weight length mismatch")
		}
		if u.NumSamples <= 0 {
			updates[i].NumSamples = 1 // default weight
		}
	}

	var totalSamples int64
	for _, u := range updates {
		totalSamples += u.NumSamples
	}

	aggregated := make([]float32, numParams)
	for i := 0; i < numParams; i++ {
		var sum float64
		for _, u := range updates {
			sum += float64(u.Weights[i]) * float64(u.NumSamples)
		}
		aggregated[i] = float32(sum / float64(totalSamples))
	}

	return aggregated, nil
}

// CoordinateWiseMedian implements coordinate-wise median aggregation.
// This is a classic Byzantine-robust algorithm. It takes the median value at each weight index,
// completely neutralizing extreme poisoned updates.
type CoordinateWiseMedian struct{}

func (m *CoordinateWiseMedian) Aggregate(baseWeights []float32, updates []LocalUpdate) ([]float32, error) {
	if len(updates) == 0 {
		return nil, errors.New("no updates to aggregate")
	}

	numParams := len(baseWeights)
	numUpdates := len(updates)
	for _, u := range updates {
		if len(u.Weights) != numParams {
			return nil, errors.New("update weight length mismatch")
		}
	}

	aggregated := make([]float32, numParams)
	temp := make([]float64, numUpdates)

	for i := 0; i < numParams; i++ {
		for j, u := range updates {
			temp[j] = float64(u.Weights[i])
		}
		sort.Float64s(temp)

		if numUpdates%2 == 1 {
			aggregated[i] = float32(temp[numUpdates/2])
		} else {
			aggregated[i] = float32((temp[numUpdates/2-1] + temp[numUpdates/2]) / 2.0)
		}
	}

	return aggregated, nil
}

// TrimmedMean implements coordinate-wise trimmed mean aggregation.
// It discards a fraction (Beta) of the highest and lowest updates for each coordinate,
// and averages the remaining.
type TrimmedMean struct {
	Beta float64 // Fraction to trim from each end (0 <= Beta < 0.5)
}

func (t *TrimmedMean) Aggregate(baseWeights []float32, updates []LocalUpdate) ([]float32, error) {
	if len(updates) == 0 {
		return nil, errors.New("no updates to aggregate")
	}
	if t.Beta < 0 || t.Beta >= 0.5 {
		return nil, errors.New("beta must be in range [0, 0.5)")
	}

	numParams := len(baseWeights)
	numUpdates := len(updates)
	for _, u := range updates {
		if len(u.Weights) != numParams {
			return nil, errors.New("update weight length mismatch")
		}
	}

	trimCount := int(math.Floor(t.Beta * float64(numUpdates)))
	if 2*trimCount >= numUpdates {
		trimCount = (numUpdates - 1) / 2
	}

	aggregated := make([]float32, numParams)
	temp := make([]float64, numUpdates)
	remainingCount := numUpdates - 2*trimCount

	for i := 0; i < numParams; i++ {
		for j, u := range updates {
			temp[j] = float64(u.Weights[i])
		}
		sort.Float64s(temp)

		var sum float64
		for j := trimCount; j < numUpdates-trimCount; j++ {
			sum += temp[j]
		}
		aggregated[i] = float32(sum / float64(remainingCount))
	}

	return aggregated, nil
}

// CosineAnomalyFilter implements cosine similarity filtering.
// It computes the average update direction (delta) and computes the cosine similarity
// of each local update delta. If it falls below Threshold, the update is rejected as anomalous/poisonous.
// Honest updates are then aggregated using standard FedAvg.
type CosineAnomalyFilter struct {
	Threshold float32
}

func (c *CosineAnomalyFilter) Aggregate(baseWeights []float32, updates []LocalUpdate) ([]float32, error) {
	if len(updates) == 0 {
		return nil, errors.New("no updates to aggregate")
	}

	numParams := len(baseWeights)
	for _, u := range updates {
		if len(u.Weights) != numParams {
			return nil, errors.New("update weight length mismatch")
		}
	}

	// 1. Calculate deltas for each update: delta_i = weight_i - baseWeight
	deltas := make([][]float32, len(updates))
	for i, u := range updates {
		deltas[i] = make([]float32, numParams)
		for j := 0; j < numParams; j++ {
			deltas[i][j] = u.Weights[j] - baseWeights[j]
		}
	}

	// 2. Calculate reference delta direction (coordinate-wise median of deltas)
	refDelta := make([]float32, numParams)
	temp := make([]float64, len(updates))
	for j := 0; j < numParams; j++ {
		for i := 0; i < len(updates); i++ {
			temp[i] = float64(deltas[i][j])
		}
		sort.Float64s(temp)
		if len(updates)%2 == 1 {
			refDelta[j] = float32(temp[len(updates)/2])
		} else {
			refDelta[j] = float32((temp[len(updates)/2-1] + temp[len(updates)/2]) / 2.0)
		}
	}

	// Magnitude of reference delta
	refMag := dotProduct(refDelta, refDelta)
	if refMag > 0 {
		refMag = float32(math.Sqrt(float64(refMag)))
	}

	// 3. Filter updates based on cosine similarity
	var validUpdates []LocalUpdate
	for i, u := range updates {
		delta := deltas[i]
		mag := dotProduct(delta, delta)
		if mag > 0 {
			mag = float32(math.Sqrt(float64(mag)))
		}

		// Calculate cosine similarity
		var similarity float32
		if mag > 0 && refMag > 0 {
			similarity = dotProduct(delta, refDelta) / (mag * refMag)
		} else {
			similarity = 1.0 // no change is honest
		}

		if similarity >= c.Threshold {
			validUpdates = append(validUpdates, u)
		}
	}

	// If all updates were filtered out (can happen if attackers dominate and skew average delta),
	// fall back to Coordinate-wise Median as a fail-safe.
	if len(validUpdates) == 0 {
		medianAgg := &CoordinateWiseMedian{}
		return medianAgg.Aggregate(baseWeights, updates)
	}

	// 4. Aggregate valid updates using FedAvg
	fedAvg := &FedAvg{}
	return fedAvg.Aggregate(baseWeights, validUpdates)
}

func dotProduct(a, b []float32) float32 {
	var dot float32
	for i := 0; i < len(a); i++ {
		dot += a[i] * b[i]
	}
	return dot
}
