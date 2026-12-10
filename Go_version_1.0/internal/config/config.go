package config

import (
	"encoding/json"
	"os"
)

const ConfigFile = "config.json"

// LoadConfig membaca berkas config.json.
// Jika berkas tidak ada, fungsi akan mengembalikan map kosong.
func LoadConfig() (map[string]string, error) {
	file, err := os.Open(ConfigFile)
	if err != nil {
		if os.IsNotExist(err) {
			return make(map[string]string), nil
		}
		return nil, err
	}
	defer file.Close()

	var cfg map[string]string
	decoder := json.NewDecoder(file)
	if err := decoder.Decode(&cfg); err != nil {
		// Jika file kosong atau format salah, asumsikan map kosong
		return make(map[string]string), nil
	}

	if cfg == nil {
		cfg = make(map[string]string)
	}

	return cfg, nil
}

// SaveConfig menyimpan perubahan map ke dalam config.json
func SaveConfig(cfg map[string]string) error {
	file, err := os.Create(ConfigFile)
	if err != nil {
		return err
	}
	defer file.Close()

	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ") // Format JSON yang rapi
	return encoder.Encode(cfg)
}

// SetProvider menambah atau memperbarui API Key provider tertentu
func SetProvider(name, key string) error {
	cfg, err := LoadConfig()
	if err != nil {
		return err
	}

	cfg[name] = key
	return SaveConfig(cfg)
}

// DeleteProvider menghapus provider dari konfigurasi
func DeleteProvider(name string) error {
	cfg, err := LoadConfig()
	if err != nil {
		return err
	}

	delete(cfg, name)
	return SaveConfig(cfg)
}
