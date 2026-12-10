package providers

import (
	"fmt"
	"io"
	"strings"
)

func UploadToProvider(name string, apiKey string, proxyReader io.ReadCloser, fileName string, fileSize int64) (string, error) {
	switch strings.ToLower(name) {
	case "pixeldrain":
		return UploadPixeldrain(apiKey, proxyReader, fileName, fileSize)
	case "doodstream":
		return UploadDoodstream(apiKey, proxyReader, fileName, fileSize)
	case "krakenfiles":
		return UploadKrakenfiles(apiKey, proxyReader, fileName, fileSize)
	case "freedlink":
		return UploadFreedlink(apiKey, proxyReader, fileName, fileSize)
	case "rpmshare":
		return UploadRpmShare(apiKey, proxyReader, fileName, fileSize)
	case "streamp2p":
		return UploadStreamP2P(apiKey, proxyReader, fileName, fileSize)
	case "player4me":
		return UploadPlayer4Me(apiKey, proxyReader, fileName, fileSize)
	case "googledrive":
		return UploadGoogleDrive(apiKey, proxyReader, fileName, fileSize)
	case "byse":
		return UploadByse(apiKey, proxyReader, fileName, fileSize)
	case "savefiles":
		return UploadSaveFiles(apiKey, proxyReader, fileName, fileSize)
	case "lulustream":
		return UploadLuluStream(apiKey, proxyReader, fileName, fileSize)
	case "voe":
		return UploadVoe(apiKey, proxyReader, fileName, fileSize)
	case "vidara":
		return UploadVidara(apiKey, proxyReader, fileName, fileSize)
	case "buzzheavier":
		return UploadBuzzheavier(apiKey, proxyReader, fileName, fileSize)
	case "depositfiles":
		return UploadDepositFiles(apiKey, proxyReader, fileName, fileSize)
	case "dropload":
		return UploadDropLoad(apiKey, proxyReader, fileName, fileSize)
	case "megaup":
		return UploadMegaUp(apiKey, proxyReader, fileName, fileSize)
	case "mirrored.to":
		return UploadMirrored(apiKey, proxyReader, fileName, fileSize)
	case "anonmp4":
		return UploadAnonMp4(apiKey, proxyReader, fileName, fileSize)
	case "hydrax":
		return UploadHydrax(apiKey, proxyReader, fileName, fileSize)
	case "streamhg":
		return UploadStreamHG(apiKey, proxyReader, fileName, fileSize)
	default:
		proxyReader.Close()
		return "", fmt.Errorf("Provider %s tidak dikenali oleh router", name)
	}
}