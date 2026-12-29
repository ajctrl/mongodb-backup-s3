package backup

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// URI database paths change mongodump's selection, so reject them even in DB mode.
// Never return a URL parser error: it can contain passwords.
func validateURI(raw string) error {
	u, err := mongoURIOptions(raw)
	if err != nil {
		return fmt.Errorf("invalid MONGODB_URI")
	}
	if u.Path != "" && u.Path != "/" {
		return fmt.Errorf("MONGODB_URI must omit the database path; set authSource in its query")
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return fmt.Errorf("invalid MONGODB_URI query")
	}
	seenReadConcern := false
	seenTimeouts := make(map[string]bool, 2)
	for key, values := range q {
		option := strings.ToLower(key)
		switch option {
		case "authmechanism":
			for _, value := range values {
				if strings.EqualFold(value, "GSSAPI") {
					return fmt.Errorf("GSSAPI authentication is unsupported in this build")
				}
			}
		case "readconcernlevel":
			if seenReadConcern || len(values) != 1 {
				return fmt.Errorf("MONGODB_URI readConcernLevel must not be repeated")
			}
			seenReadConcern = true
		case "readpreference", "readpreferencetags", "maxstalenessseconds":
			return fmt.Errorf("use MONGODB_READ_PREFERENCE instead of read preference URI options")
		case "sockettimeoutms", "timeoutms":
			// Tools 100.19.1 accepts these URI options but does not apply an
			// operation timeout. Do not silently promise a bound on stalled I/O.
			return fmt.Errorf("MongoDB Tools does not support socketTimeoutMS or timeoutMS; remove these options from MONGODB_URI")
		case "serverselectiontimeoutms", "connecttimeoutms":
			// Tools 100.19.1 fixes the 1000x unit error, but still converts
			// URI milliseconds to integer seconds. Reject truncation and zero
			// (which can select a default or disable a timeout).
			if len(values) != 1 || seenTimeouts[option] {
				return fmt.Errorf("MONGODB_URI timeout options must not be repeated")
			}
			seenTimeouts[option] = true
			milliseconds, err := strconv.ParseInt(values[0], 10, 64)
			if err != nil || milliseconds < 1000 || milliseconds%1000 != 0 || milliseconds > int64((1<<63-1)/time.Millisecond) {
				return fmt.Errorf("MONGODB_URI serverSelectionTimeoutMS and connectTimeoutMS must be positive whole seconds expressed in milliseconds (e.g. 2000)")
			}
		}
	}
	return nil
}

// net/url assumes one host and rejects valid MongoDB seed lists containing
// several ports. Parse credentials/path/query using a placeholder authority;
// the MongoDB driver and Database Tools validate the actual seed list.
func mongoURIOptions(raw string) (*url.URL, error) {
	scheme, rest, ok := strings.Cut(raw, "://")
	if !ok || (scheme != "mongodb" && scheme != "mongodb+srv") || strings.ContainsAny(raw, " \t\r\n\x00#") {
		return nil, fmt.Errorf("invalid MONGODB_URI")
	}
	end := strings.IndexAny(rest, "/?")
	if end < 0 {
		end = len(rest)
	}
	authority, suffix := rest[:end], rest[end:]
	userinfo, hosts := "", authority
	if at := strings.LastIndexByte(authority, '@'); at >= 0 {
		userinfo, hosts = authority[:at+1], authority[at+1:]
	}
	for _, host := range strings.Split(hosts, ",") {
		if host == "" {
			return nil, fmt.Errorf("invalid MONGODB_URI")
		}
	}
	u, err := url.Parse(scheme + "://" + userinfo + "mongodb.invalid" + suffix)
	if err != nil {
		return nil, fmt.Errorf("invalid MONGODB_URI")
	}
	return u, nil
}

func (c Config) requireConnection() error {
	if c.URI == "" {
		return fmt.Errorf("set MONGODB_URI or MONGODB_URI_FILE")
	}
	if err := validateURI(c.URI); err != nil {
		return err
	}
	if c.TLSCA != "" {
		// Resolve TLS exactly as the metadata client does, including SRV defaults.
		_, _, err := metadataOptions(c)
		return err
	}
	return nil
}

func (c Config) requireDatabaseAuthSource() error {
	u, err := mongoURIOptions(c.URI)
	if err != nil {
		return err
	}
	authenticated := u.User != nil
	hasSource := false
	for key, values := range u.Query() {
		if strings.EqualFold(key, "authSource") {
			if hasSource || len(values) != 1 || values[0] == "" {
				return fmt.Errorf("database-scoped dumps require a single nonempty authSource")
			}
			hasSource = true
		}
		if strings.EqualFold(key, "authMechanism") {
			authenticated = true
		}
	}
	if authenticated && !hasSource {
		return fmt.Errorf("database-scoped dumps require explicit authSource in an authenticated MONGODB_URI")
	}
	return nil
}

func (c Config) requireRestoreConnection() error {
	if err := c.requireConnection(); err != nil {
		return err
	}
	// The URI/query are already validated. Avoid a driver parse here: SRV
	// resolution would start network work before validating restore settings.
	u, _ := mongoURIOptions(c.URI)
	q, _ := url.ParseQuery(u.RawQuery)
	seen := false
	for key, values := range q {
		if !strings.EqualFold(key, "w") {
			continue
		}
		if seen || len(values) != 1 {
			return fmt.Errorf("restore requires a single MONGODB_URI write concern w option")
		}
		seen = true
		// Match the driver's integer interpretation, including 00 and -0.
		// Named write concerns remain valid; the tools validate their names.
		if w, err := strconv.Atoi(values[0]); err == nil && w == 0 {
			return fmt.Errorf("restore requires acknowledged writes; remove w=0 from MONGODB_URI or use w=1 or w=majority")
		}
	}
	return nil
}
