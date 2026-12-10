package providers

import "io"

// UploadPlayer4Me menggunakan protokol TUS via fungsi generic UploadViaTus
func UploadPlayer4Me(apiKey string, proxyReader io.ReadCloser, fileName string, fileSize int64) (string, error) {
	baseUrl := "https://player4me.com/api/v1"
	watchFormat := "https://jinwoostream.4meplayer.com/#%s"
	return UploadViaTus(baseUrl, watchFormat, apiKey, proxyReader, fileName, fileSize)
}
