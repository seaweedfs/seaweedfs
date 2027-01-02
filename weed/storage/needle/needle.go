package needle

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/images"
	. "github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	NeedleChecksumSize = 4
	PairNamePrefix     = "Seaweed-"
)

// framingPairs are the response headers that only the server sets.
var framingPairs = map[string]bool{
	"Content-Length": true, "Content-Range": true, "Transfer-Encoding": true,
	"Connection": true, "Keep-Alive": true, "Te": true, "Trailer": true, "Upgrade": true,
	"Proxy-Connection": true, "Proxy-Authenticate": true, "Proxy-Authorization": true,
}

// IsFramingPair reports whether a pair, named without PairNamePrefix, would
// frame the response or control its connection. Such a pair is neither stored
// nor returned.
func IsFramingPair(name string) bool {
	return framingPairs[http.CanonicalHeaderKey(name)]
}

/*
* A Needle means a uploaded and stored file.
* Needle file size is limited to 4GB for now.
 */
type Needle struct {
	Cookie Cookie   `comment:"random number to mitigate brute force lookups"`
	Id     NeedleId `comment:"needle id"`
	// Size counts bytes between the header and checksum. A needle written with no Data has Size 0.
	// V1 counts only Data. V2 and V3 count DataSize (4 bytes), Data, Flags (1 byte),
	// and any fields present according to Flags: NameSize and Name, MimeSize and Mime,
	// LastModified (5 bytes), Ttl (2 bytes), and PairsSize and Pairs.
	Size Size `comment:"needle body size in bytes"`

	DataSize     uint32 `comment:"Data size"` //version2
	Data         []byte `comment:"The actual file data"`
	Flags        byte   `comment:"boolean flags"` //version2
	NameSize     uint8  //version2
	Name         []byte `comment:"maximum 255 characters"` //version2
	MimeSize     uint8  //version2
	Mime         []byte `comment:"maximum 255 characters"` //version2
	PairsSize    uint16 //version2
	Pairs        []byte `comment:"additional name value pairs, json format, maximum 64kB"`
	LastModified uint64 //only store LastModifiedBytesLength bytes, which is 5 bytes to disk
	Ttl          *TTL

	Checksum   CRC    `comment:"CRC32 to check integrity"`
	AppendAtNs uint64 `comment:"append timestamp in nano seconds"` //version3
	Padding    []byte `comment:"Aligned to 8 bytes"`
}

func (n *Needle) String() (str string) {
	str = fmt.Sprintf("%s Size:%d, DataSize:%d, Name:%s, Mime:%s Compressed:%v", formatNeedleIdCookie(n.Id, n.Cookie), n.Size, n.DataSize, n.Name, n.Mime, n.IsCompressed())
	return
}

func CreateNeedleFromRequest(r *http.Request, fixJpgOrientation bool, sizeLimit int64, bytesBuffer *bytes.Buffer) (n *Needle, originalSize int, contentMd5 string, e error) {
	n = new(Needle)
	pu, e := ParseUpload(r, sizeLimit, bytesBuffer)
	if e != nil {
		return
	}
	n.Data = pu.Data
	originalSize = pu.OriginalDataSize
	n.LastModified = pu.ModifiedTime
	n.Ttl = pu.Ttl
	contentMd5 = pu.ContentMd5

	if len(pu.FileName) < 256 {
		n.Name = []byte(pu.FileName)
		n.SetHasName()
	}
	if len(pu.MimeType) < 256 {
		n.Mime = []byte(pu.MimeType)
		n.SetHasMime()
	}
	if len(pu.PairMap) != 0 {
		trimmedPairMap := make(map[string]string)
		for k, v := range pu.PairMap {
			trimmedPairMap[k[len(PairNamePrefix):]] = v
		}

		pairs, _ := json.Marshal(trimmedPairMap)
		if len(pairs) < 65536 {
			n.Pairs = pairs
			n.PairsSize = uint16(len(pairs))
			n.SetHasPairs()
		}
	}
	if pu.IsGzipped {
		// println(r.URL.Path, "is set to compressed", pu.FileName, pu.IsGzipped, "dataSize", pu.OriginalDataSize)
		n.SetIsCompressed()
	}
	if n.LastModified == 0 {
		n.LastModified = uint64(time.Now().Unix())
	}
	n.SetHasLastModifiedDate()
	if n.Ttl != EMPTY_TTL {
		n.SetHasTtl()
	}

	if pu.IsChunkedFile {
		n.SetIsChunkManifest()
	}

	if fixJpgOrientation && isJpeg(pu.FileName, pu.MimeType) {
		if n.Data, e = images.FixJpgOrientation(r.Context(), n.Data); e != nil {
			return
		}
	}

	n.Checksum = NewCRC(n.Data)

	if e = n.ParseUploadPath(r.URL.Path); e != nil {
		return
	}
	e = n.checkDataSize()

	return
}

func isJpeg(fileName, mimeType string) bool {
	loweredName := strings.ToLower(fileName)
	return mimeType == "image/jpeg" || strings.HasSuffix(loweredName, ".jpg") || strings.HasSuffix(loweredName, ".jpeg")
}

// Decompress replaces gzipped data with the bytes it holds, at most sizeLimit
// of them, and fixes the orientation that could not be read before.
func (n *Needle) Decompress(ctx context.Context, fixJpgOrientation bool, sizeLimit int64) error {
	reader, err := util.NewGzipReader(bytes.NewReader(n.Data), sizeLimit+1)
	if err != nil {
		return fmt.Errorf("decompress needle %s: %w", n.Id, err)
	}
	defer reader.Close()
	var data bytes.Buffer
	size, err := readUploadBody(&data, reader, sizeLimit, 0)
	if err != nil {
		return fmt.Errorf("decompress needle %s: %w", n.Id, err)
	}
	if size > sizeLimit {
		return fmt.Errorf("file over the limited %d bytes", sizeLimit)
	}
	n.Data = data.Bytes()
	if fixJpgOrientation && isJpeg(string(n.Name), string(n.Mime)) {
		if n.Data, err = images.FixJpgOrientation(ctx, n.Data); err != nil {
			return fmt.Errorf("decompress needle %s: %w", n.Id, err)
		}
	}
	n.Checksum = NewCRC(n.Data)
	n.Flags &^= FlagIsCompressed
	return n.checkDataSize()
}

// ParseUploadPath takes the file id after the last comma of an upload's URL path.
func (n *Needle) ParseUploadPath(urlPath string) error {
	fid := urlPath[strings.LastIndex(urlPath, ",")+1:]
	if dotSep := strings.LastIndex(fid, "."); dotSep >= 0 {
		fid = fid[:dotSep]
	}
	return n.ParsePath(fid)
}

func (n *Needle) ParsePath(fid string) (err error) {
	length := len(fid)
	if length <= CookieSize*2 {
		return fmt.Errorf("Invalid fid: %s", fid)
	}
	delta := ""
	deltaIndex := strings.LastIndex(fid, "_")
	if deltaIndex > 0 {
		fid, delta = fid[0:deltaIndex], fid[deltaIndex+1:]
	}
	n.Id, n.Cookie, err = ParseNeedleIdCookie(fid)
	if err != nil {
		return err
	}
	if delta != "" {
		if d, e := strconv.ParseUint(delta, 10, 64); e == nil {
			if d > math.MaxUint64-uint64(n.Id) {
				return fmt.Errorf("delta %d overflows needle id %x", d, n.Id)
			}
			n.Id += Uint64ToNeedleId(d)
		} else {
			return e
		}
	}
	return err
}

func GetAppendAtNs(volumeLastAppendAtNs uint64) uint64 {
	return max(uint64(time.Now().UnixNano()), volumeLastAppendAtNs+1)
}

func (n *Needle) UpdateAppendAtNs(volumeLastAppendAtNs uint64) {
	n.AppendAtNs = max(uint64(time.Now().UnixNano()), volumeLastAppendAtNs+1)
}

func ParseNeedleIdCookie(key_hash_string string) (NeedleId, Cookie, error) {
	if len(key_hash_string) <= CookieSize*2 {
		return NeedleIdEmpty, 0, fmt.Errorf("KeyHash is too short.")
	}
	if len(key_hash_string) > (NeedleIdSize+CookieSize)*2 {
		return NeedleIdEmpty, 0, fmt.Errorf("KeyHash is too long.")
	}
	split := len(key_hash_string) - CookieSize*2
	needleId, err := ParseNeedleId(key_hash_string[:split])
	if err != nil {
		return NeedleIdEmpty, 0, fmt.Errorf("Parse needleId error: %w", err)
	}
	cookie, err := ParseCookie(key_hash_string[split:])
	if err != nil {
		return NeedleIdEmpty, 0, fmt.Errorf("Parse cookie error: %w", err)
	}
	return needleId, cookie, nil
}

func (n *Needle) LastModifiedString() string {
	return time.Unix(int64(n.LastModified), 0).Format("2006-01-02T15:04:05")
}

func max(x, y uint64) uint64 {
	if x <= y {
		return y
	}
	return x
}
