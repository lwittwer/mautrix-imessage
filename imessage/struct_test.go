package imessage

import "testing"

func TestStripSMSFilterSuffix(t *testing.T) {
	for in, want := range map[string]string{
		"22395(smsft)":        "22395",
		"22395(smsft)(smsft)": "22395",
		"28102(smsft_fi)":     "28102",
		"+15551234567(smsfp)": "+15551234567",
		"+15551234567":        "+15551234567",
		"bank(smsft)@x.com":   "bank(smsft)@x.com",
		"01234(smsft":         "01234(smsft",
		"22395(other)":        "22395(other)",
		"":                    "",
	} {
		if got := StripSMSFilterSuffix(in); got != want {
			t.Errorf("StripSMSFilterSuffix(%q) = %q, want %q", in, got, want)
		}
	}
}
