package substrate

import "testing"

func TestWakeupProbeTimeoutSeconds(t *testing.T) {
	for env, want := range map[string]int32{"": 30, "120": 120, "0": 30, "-5": 30, "x": 30} {
		t.Setenv("AX_WAKEUP_PROBE_TIMEOUT_SECONDS", env)
		if got := wakeupProbeTimeoutSeconds(); got != want {
			t.Errorf("env %q: got %d, want %d", env, got, want)
		}
	}
}
