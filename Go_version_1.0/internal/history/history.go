package history

import (
	"encoding/json"
	"os"
	"sync"
	"time"
)

const HistoryFile = "upload_history.json"

// UploadRecord menyimpan satu catatan unggahan
type UploadRecord struct {
	Timestamp    string `json:"timestamp"`
	FileName     string `json:"file_name"`
	FileSize     int64  `json:"file_size_bytes"`
	ProviderName string `json:"provider"`
	ResultURL    string `json:"result_url"`
	Status       string `json:"status"` // "berhasil" atau "gagal"
	ErrorMsg     string `json:"error,omitempty"`
}

var mu sync.Mutex

// LoadHistory membaca seluruh riwayat unggahan dari file JSON
func LoadHistory() ([]UploadRecord, error) {
	mu.Lock()
	defer mu.Unlock()

	file, err := os.Open(HistoryFile)
	if err != nil {
		if os.IsNotExist(err) {
			return []UploadRecord{}, nil
		}
		return nil, err
	}
	defer file.Close()

	var records []UploadRecord
	decoder := json.NewDecoder(file)
	if err := decoder.Decode(&records); err != nil {
		return []UploadRecord{}, nil
	}
	return records, nil
}

// SaveRecord menambahkan satu catatan baru ke dalam file riwayat
func SaveRecord(record UploadRecord) error {
	mu.Lock()
	defer mu.Unlock()

	// Baca riwayat yang sudah ada
	var records []UploadRecord
	file, err := os.Open(HistoryFile)
	if err == nil {
		json.NewDecoder(file).Decode(&records)
		file.Close()
	}

	// Set timestamp otomatis
	record.Timestamp = time.Now().Format("2006-01-02 15:04:05")

	// Tambah record baru
	records = append(records, record)

	// Simpan kembali
	outFile, err := os.Create(HistoryFile)
	if err != nil {
		return err
	}
	defer outFile.Close()

	encoder := json.NewEncoder(outFile)
	encoder.SetIndent("", "  ")
	return encoder.Encode(records)
}
