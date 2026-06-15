package stellnula

type Snapshot struct {
	Revision int64         `json:"revision"`
	Checksum string        `json:"checksum"`
	Entries  []ConfigEntry `json:"entries"`
}

func (s Snapshot) AsMap() map[string]string {
	values := make(map[string]string, len(s.Entries))
	for _, entry := range s.Entries {
		values[entry.ConfigKey] = entry.Value()
	}
	return values
}

func (s Snapshot) GetValue(configKey string) (string, bool) {
	values := s.AsMap()
	value, ok := values[configKey]
	return value, ok
}

type ConfigEntry struct {
	ConfigKey string `json:"configKey"`
	Content   string `json:"content"`
	ValueText string `json:"value"`
}

func (e ConfigEntry) Value() string {
	if e.Content != "" {
		return e.Content
	}
	return e.ValueText
}
