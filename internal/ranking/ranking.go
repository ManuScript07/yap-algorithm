package ranking

import (
	"math"
	"sort"
	"time"
	"yap-algorithm/internal/domain"
)

const Version = "hybrid-v1"

const (
	semanticFeature = 0
	semanticWeight  = 0.46
	visualWeight    = 0.16
)

// Feature order is a versioned contract with the model service and training export.
var FeatureNames = []string{"semantic", "social", "quality", "freshness", "negative_similarity", "low_exposure", "nearby", "seen"}

type Candidate struct {
	ID, AuthorID                     string
	PostVersion                      int
	CreatedAt                        time.Time
	Embedding                        []float64
	Visual                           float64
	Sources                          []string
	Social, Nearby                   bool
	Impressions, Likes, Reposts      int
	AuthorImpressions, AuthorViewers int
	HasAuthorExposure                bool
	Seen                             bool
	Features                         []float64
	Score                            float64
	Reasons                          []string
}
type Interest struct {
	Vector    []float64
	Weight    float64
	UpdatedAt time.Time
	Negative  bool
}

func Features(c Candidate, interests []Interest, now time.Time) []float64 {
	positive, negative := 0.0, 0.0
	for _, p := range interests {
		sim := semanticSimilarity(c.Embedding, p.Vector)
		decay := math.Exp(-math.Max(0, now.Sub(p.UpdatedAt).Hours()) / (24 * 7))
		confidence := math.Min(1, p.Weight/3) * decay
		if p.Negative {
			negative = math.Max(negative, sim*confidence)
		} else {
			positive = math.Max(positive, sim*confidence)
		}
	}
	age := math.Max(0, now.Sub(c.CreatedAt).Hours())
	quality := math.Min(1, (float64(c.Likes)+2*float64(c.Reposts)+1)/(float64(c.Impressions)+20))
	exposure := 1 / math.Sqrt(1+float64(c.Impressions)/20)
	if c.HasAuthorExposure {
		exposure = 1 / math.Sqrt(1+float64(c.AuthorViewers)/20+float64(c.AuthorImpressions)/200)
	}
	return []float64{positive, boolf(c.Social), quality, math.Exp(-age / 48), negative, exposure, boolf(c.Nearby), boolf(c.Seen)}
}
func Score(candidates []Candidate, interests []Interest, now time.Time) {
	for i := range candidates {
		c := &candidates[i]
		c.Features = Features(*c, interests, now)
		f := c.Features
		c.Score = semanticWeight*f[semanticFeature] + 0.13*f[1] + 0.10*f[2] + 0.16*f[3] + 0.10*f[5] + 0.05*f[6] - 0.50*f[4] - 0.18*f[7]
		c.Reasons = []string{}
		if boost := visualContribution(c.Visual, f[semanticFeature]); boost > 0 {
			c.Score += boost
			c.Reasons = append(c.Reasons, "similar_photos")
		}
		if f[semanticFeature] > .2 {
			c.Reasons = append(c.Reasons, "similar_interests")
		}
		if c.Social {
			c.Reasons = append(c.Reasons, "social_connection")
		}
		if c.Nearby {
			c.Reasons = append(c.Reasons, "nearby")
		}
		if underexposed(*c) {
			c.Reasons = append(c.Reasons, "discover_post")
		}
	}
}

// Visual relevance can fill part of the semantic budget. An irrelevant
// caption leaves the visual score intact, while a strong E5 score leaves less
// room for a second signal. The original photo-only weight is the maximum gain.
func visualContribution(visual, semantic float64) float64 {
	if !(visual > 0 && visual <= 1) {
		return 0
	}
	return visualWeight * visual * max(0, 1-semantic)
}

func semanticSimilarity(candidate, interest []float64) float64 {
	return math.Max(0, (domain.Cosine(candidate, interest)-0.65)/0.35)
}

// Rerank uses MMR and author saturation. Ties are deterministic across retries.
// Exploration is reserved for eligible, low-exposure candidates, never bypasses access.
func Rerank(in []Candidate, limit int, exploreEvery int) []Candidate {
	pool := append([]Candidate(nil), in...)
	sort.Slice(pool, func(i, j int) bool {
		if pool[i].Score == pool[j].Score {
			return pool[i].ID < pool[j].ID
		}
		return pool[i].Score > pool[j].Score
	})
	if limit > len(pool) {
		limit = len(pool)
	}
	out := make([]Candidate, 0, limit)
	authors := map[string]int{}
	maxSimilarity := make([]float64, len(pool))
	for len(out) < limit {
		best, bestValue := -1, math.Inf(-1)
		explore := exploreEvery > 0 && (len(out)+1)%exploreEvery == 0
		for i, c := range pool {
			if c.ID == "" {
				continue
			}
			v := c.Score - 0.15*maxSimilarity[i] - 0.12*float64(authors[c.AuthorID])
			if len(out) > 0 && out[len(out)-1].AuthorID == c.AuthorID {
				v -= 0.25
			}
			if explore && underexposed(c) {
				v += 0.20
			}
			if v > bestValue {
				best, bestValue = i, v
			}
		}
		if best < 0 {
			break
		}
		c := pool[best]
		if explore && underexposed(c) {
			c.Reasons = append(c.Reasons, "exploration")
		}
		out = append(out, c)
		authors[c.AuthorID]++
		pool[best].ID = ""
		for i := range pool {
			if pool[i].ID != "" {
				maxSimilarity[i] = math.Max(maxSimilarity[i], domain.Cosine(pool[i].Embedding, c.Embedding))
			}
		}
	}
	return out
}
func boolf(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

func underexposed(c Candidate) bool {
	if c.HasAuthorExposure {
		return c.AuthorViewers < 20 && c.AuthorImpressions < 200
	}
	return c.Impressions < 20
}
