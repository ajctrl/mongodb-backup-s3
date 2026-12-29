package backup

import (
	"bytes"
	"context"
	"errors"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/drivertest"
)

type laggingFirstDatabase struct {
	*appTestSource
	selections []string
	members    []*appTestSource
}

func (s *laggingFirstDatabase) selectMember(_ context.Context, c Config) (dumpMember, error) {
	s.selections = append(s.selections, c.ReadPreference)
	if len(s.selections) == 1 {
		return dumpMember{}, errors.New("replication delayed")
	}
	member := &appTestSource{names: s.names}
	s.members = append(s.members, member)
	return dumpMember{uri: c.URI, source: member}, nil
}

func TestSecondaryFallbackIsScopedToOneDatabase(t *testing.T) {
	a, store, src, log := newAppTest(t, "per-database")
	src.names = []string{"first", "second"}
	source := &laggingFirstDatabase{appTestSource: src}
	var warnings bytes.Buffer
	a.Err = &warnings
	a.newSource = func(context.Context, Config) (Source, error) { return source, nil }
	a.Config.Database = ""
	a.Config.Databases = src.names
	a.Config.ReadPreference = "secondary"
	if err := a.Backup(t.Context()); err != nil {
		t.Fatal(err)
	}
	commands := readAppCommandLog(t, log)
	if len(store.objects) != 2 || !reflect.DeepEqual(source.selections, []string{"secondary", "primary", "secondary"}) || strings.Count(commands, "--readPreference=primary\n") != 2 || strings.Count(commands, "--readPreference=secondary\n") != 2 || !strings.Contains(warnings.String(), "using the primary for this database") {
		t.Fatalf("unexpected scoped fallback, selections=%v commands=%s", source.selections, commands)
	}
	if src.inspections != 0 || !src.closed || len(source.members) != 2 {
		t.Fatal("expected a separate metadata connection for each database")
	}
	for _, m := range source.members {
		if m.inspections != 2 || !m.closed {
			t.Fatalf("member inspections=%d, closed=%v", m.inspections, m.closed)
		}
	}
}

func TestFallbackPrimaryRequiresRequestedMajoritySnapshot(t *testing.T) {
	const host = "node:27017"
	hello := bson.D{
		{Key: "ok", Value: 1}, {Key: "me", Value: host}, {Key: "hosts", Value: bson.A{host}},
		{Key: "setName", Value: "rs"}, {Key: "isWritablePrimary", Value: true},
		{Key: "electionId", Value: bson.NewObjectID()},
		{Key: "lastWrite", Value: bson.M{
			"opTime":         bson.M{"ts": bson.Timestamp{T: 2}},
			"majorityOpTime": bson.M{"ts": bson.Timestamp{T: 1}},
		}},
	}
	for _, concern := range []string{"local", "majority"} {
		t.Run(concern, func(t *testing.T) {
			opts := options.Client()
			opts.Deployment = drivertest.NewMockDeployment(hello, hello)
			client, err := mongo.Connect(opts)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Disconnect(context.Background())
			source := mongoSource{client: client, pref: readpref.Primary()}
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			pinned, _, err := source.verifiedMemberURI(ctx, "mongodb://"+host+"/?readConcernLevel="+concern)
			if concern == "local" {
				if err != nil || pinned == "" {
					t.Fatalf("local primary selection: %q, %v", pinned, err)
				}
			} else if !errors.Is(err, context.DeadlineExceeded) || pinned != "" {
				t.Fatalf("majority primary selection: %q, %v", pinned, err)
			}
		})
	}
}

func TestMemberInspectionsUsePrimaryForElectionAndInventory(t *testing.T) {
	connect := func(responses ...bson.D) *mongo.Client {
		t.Helper()
		opts := options.Client()
		opts.Deployment = drivertest.NewMockDeployment(responses...)
		client, err := mongo.Connect(opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { client.Disconnect(context.Background()) })
		return client
	}
	// Each client has only the responses for the commands it should receive.
	election := bson.NewObjectID()
	topology := connect(
		bson.D{{Key: "ok", Value: 1}, {Key: "setName", Value: "rs"}, {Key: "isWritablePrimary", Value: true}, {Key: "electionId", Value: election}},
		bson.D{{Key: "ok", Value: 1}, {Key: "parsed", Value: bson.M{}}},
		bson.D{{Key: "ok", Value: 1}, {Key: "databases", Value: bson.A{bson.M{"name": "app"}}}},
	)
	member := connect(
		bson.D{{Key: "ok", Value: 1}, {Key: "version", Value: "9.0.9"}},
		bson.D{{Key: "ok", Value: 1}, {Key: "featureCompatibilityVersion", Value: bson.M{"version": "9.0"}}},
		bson.D{{Key: "ok", Value: 1}, {Key: "config", Value: bson.M{"_id": "rs"}}},
	)
	source := mongoSource{client: member, pref: readpref.Secondary(), topology: topology}
	snapshot, err := source.Inspect(t.Context(), "per-database")
	if err != nil || snapshot.ElectionID != election || snapshot.ServerVersion != "9.0.9" || snapshot.FCV != "9.0" || len(snapshot.ReplicaSet) == 0 {
		t.Fatalf("member inspection: %+v, %v", snapshot, err)
	}
	if err := checkDatabase(t.Context(), &source, "app", false); err != nil {
		t.Fatal(err)
	}
}

func TestDirectDumpURIWithoutTrailingSlash(t *testing.T) {
	for _, raw := range []string{"mongodb://host:27017", "mongodb+srv://example.invalid"} {
		pinned, err := directDumpURI(raw, "member:27017", "rs0")
		if err != nil {
			t.Fatal(err)
		}
		if err := options.Client().ApplyURI(pinned).Validate(); err != nil {
			t.Fatalf("invalid direct URI for %s: %v", raw, err)
		}
	}
}

func TestDirectDumpURIPreservesConnectionOptions(t *testing.T) {
	for _, raw := range []string{
		"mongodb+srv://reader:p%40ss@example.invalid/?authSource=admin&srvMaxHosts=1&authMechanism=SCRAM-SHA-256",
		"mongodb://reader:p%40ss@one.invalid:27017,two.invalid:27017/?authSource=admin&TLS=true&directConnection=false&authMechanism=SCRAM-SHA-256",
	} {
		pinned, err := directDumpURI(raw, "[::1]:29000", "rs1")
		if err != nil {
			t.Fatal(err)
		}
		u, err := url.Parse(pinned)
		if err != nil {
			t.Fatal(err)
		}
		q := u.Query()
		password, _ := u.User.Password()
		if u.Scheme != "mongodb" || u.Host != "[::1]:29000" || password != "p@ss" ||
			q.Get("authSource") != "admin" || q.Get("authMechanism") != "SCRAM-SHA-256" ||
			q.Get("replicaSet") != "rs1" || q.Get("directConnection") != "true" || q.Has("srvMaxHosts") ||
			(q.Get("tls") != "true" && q.Get("TLS") != "true") {
			t.Fatal("pinned connection lost authentication, TLS, or replica set settings")
		}
	}
}
