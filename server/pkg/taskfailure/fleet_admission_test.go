package taskfailure

import "testing"

// fleetAdmissionRefusalWitness is the exact refusal text the local Fleet
// admission layer emits when its session-binding store is at capacity (the
// llama-cluster door's ADMISSION_NO_CAPACITY_MESSAGE). The producer appends any
// surface detail in parentheses AFTER this phrase, so the witness below is the
// stable leading form.
const fleetAdmissionRefusalWitness = "local Fleet admission has no capacity available for a new session binding; retry later"

// TestClassifyFleetAdmissionNoCapacity pins STOE-1760: the local Fleet
// admission no-capacity refusal must classify to its dedicated reason, not the
// broad agent_error.provider_capacity_or_rate_limit bucket. Before this rule
// existed the refusal folded into rule 5 via the bare "no capacity available"
// phrase and stayed terminal, because that bucket is deliberately not on the
// retry allowlist.
func TestClassifyFleetAdmissionNoCapacity(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		in   string
		want Reason
	}{
		{"exact witness", fleetAdmissionRefusalWitness, ReasonFleetAdmissionNoCapacity},
		{"witness with producer detail suffix", fleetAdmissionRefusalWitness + " (session store at 32/32)", ReasonFleetAdmissionNoCapacity},
		{"API Error wrapper", "API Error: " + fleetAdmissionRefusalWitness, ReasonFleetAdmissionNoCapacity},
		{"case-insensitive", "LOCAL FLEET ADMISSION HAS NO CAPACITY AVAILABLE FOR A NEW SESSION BINDING; RETRY LATER", ReasonFleetAdmissionNoCapacity},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(tc.in); got != tc.want {
				t.Errorf("Classify(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

// TestClassifyFleetAdmissionDoesNotStealNeighbours proves the dedicated rule is
// narrow: it fires only on the Fleet refusal witness and leaves every bucket
// around it exactly as it was. In particular a genuine provider rate limit must
// stay in the broad capacity bucket (which is NOT retried), and a genuine
// context overflow must stay context_overflow.
func TestClassifyFleetAdmissionDoesNotStealNeighbours(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		in   string
		want Reason
	}{
		// Genuine provider rate limiting stays in the broad capacity bucket.
		{"provider 429", "API Error: 429 Too Many Requests", ReasonAgentProviderCapacityOrRateLimit},
		{"provider rate limit text", "Rate limit exceeded, please retry", ReasonAgentProviderCapacityOrRateLimit},
		{"provider 529 overloaded", "API Error: 529 Overloaded", ReasonAgentProviderCapacityOrRateLimit},
		// A bare "no capacity available" WITHOUT the Fleet session-binding
		// witness still lands in the broad capacity bucket.
		{"generic no capacity", "No capacity available at the provider", ReasonAgentProviderCapacityOrRateLimit},
		// Genuine context overflow is preserved (the delivery order requires it).
		{"context length exceeded", "Error: context length exceeded for model gpt-4", ReasonAgentContextOverflow},
		{"context window limit", "API Error: The model has reached its context window limit.", ReasonAgentContextOverflow},
		// The Fleet admission DEADLINE witness is a different refusal and keeps
		// classifying as provider_network (already retryable via rule 7).
		{"fleet deadline witness", "local Fleet admission deadline exceeded while waiting for a free slot; retry later", ReasonAgentProviderNetwork},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(tc.in); got != tc.want {
				t.Errorf("Classify(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

// TestNormalizeDaemonReasonFleetAdmission covers the mixed-version upgrade: an
// un-upgraded daemon reports agent_error.provider_capacity_or_rate_limit for the
// Fleet refusal (its rule 5 matches the bare phrase), and the server must upgrade
// that to the dedicated retryable reason using the witness — while leaving a
// genuine provider rate limit alone.
func TestNormalizeDaemonReasonFleetAdmission(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		reason string
		in     string
		want   Reason
	}{
		{
			"upgrade capacity bucket on the witness",
			string(ReasonAgentProviderCapacityOrRateLimit),
			fleetAdmissionRefusalWitness,
			ReasonFleetAdmissionNoCapacity,
		},
		{
			"upgrade catchall on the witness",
			string(ReasonAgentUnknown),
			fleetAdmissionRefusalWitness,
			ReasonFleetAdmissionNoCapacity,
		},
		{
			"upgrade coarse bucket on the witness",
			"agent_error",
			fleetAdmissionRefusalWitness,
			ReasonFleetAdmissionNoCapacity,
		},
		{
			"genuine provider 429 is NOT upgraded",
			string(ReasonAgentProviderCapacityOrRateLimit),
			"API Error: 429 Too Many Requests",
			ReasonAgentProviderCapacityOrRateLimit,
		},
		{
			"already-dedicated reason is left alone",
			string(ReasonFleetAdmissionNoCapacity),
			fleetAdmissionRefusalWitness,
			ReasonFleetAdmissionNoCapacity,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := NormalizeDaemonReason(tc.reason, tc.in); got != tc.want {
				t.Errorf("NormalizeDaemonReason(%q, %q) = %q, want %q", tc.reason, tc.in, got, tc.want)
			}
		})
	}
}

// TestFleetAdmissionReasonInAllReasons guards the Prometheus pre-warm fixture:
// the new reason must be part of AllReasons so its series exists before the
// first failure of that kind.
func TestFleetAdmissionReasonInAllReasons(t *testing.T) {
	t.Parallel()
	for _, r := range AllReasons() {
		if r == ReasonFleetAdmissionNoCapacity {
			return
		}
	}
	t.Fatalf("AllReasons() is missing %q", ReasonFleetAdmissionNoCapacity)
}
