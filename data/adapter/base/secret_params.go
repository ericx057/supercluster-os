package base

// FillSecretParams returns a copy of opts with each secret value set on the key it names,
// unless opts already sets that key.
func FillSecretParams(opts, secrets map[string]string) map[string]string {
	if len(secrets) == 0 {
		return opts
	}
	out := make(map[string]string, len(opts)+len(secrets))
	for k, v := range opts {
		out[k] = v
	}
	for k, v := range secrets {
		if out[k] == "" {
			out[k] = v
		}
	}
	return out
}
