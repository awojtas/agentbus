package main

import "testing"

func TestNext(t *testing.T) {
	const mod = "github.com/awojtas/agentbus"
	for _, c := range []struct {
		name, last, subject, protoLast, protoNow, module, want string
	}{
		{"first release", "", "feat: start", "", "1.0", mod, "v0.1.0"},
		{"compatible change is the next minor", "v0.18.0", "fix(client): x (#29)", "2.0", "2.0", mod, "v0.19.0"},
		{"protocol minor is the next minor", "v1.3.0", "feat(wire): new field (#40)", "2.0", "2.1", mod, "v1.4.0"},
		{"breaking title is the next major", "v0.18.0", "feat(release)!: majors (#33)", "2.0", "2.0", mod, "v1.0.0"},
		{"scoped-less breaking title", "v1.2.0", "feat!: x (#50)", "2.0", "2.0", mod + "/v2", "v2.0.0"},
		{"protocol major is the next major", "v0.16.0", "feat(wire): protocol 2.0 (#30)", "1.4", "2.0", mod, "v1.0.0"},
		{"minor past v2 keeps the path", "v2.0.0", "fix: y (#60)", "2.0", "2.0", mod + "/v2", "v2.1.0"},
		{"a bang later in the subject is not breaking", "v1.0.0", "fix: say feat!: in docs (#61)", "2.0", "2.0", mod, "v1.1.0"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := next(c.last, c.subject, c.protoLast, c.protoNow, c.module)
			if err != nil {
				t.Fatal(err)
			}
			if got != c.want {
				t.Fatalf("got %s, want %s", got, c.want)
			}
		})
	}
}

// Go needs /vN on the module path from v2 on, or hosts can't `go get` the tag.
func TestNextRefusesAModulePathThatDoesNotMatch(t *testing.T) {
	const mod = "github.com/awojtas/agentbus"
	for _, c := range []struct {
		name, last, subject, module string
	}{
		{"v2 without /v2", "v1.4.0", "feat!: x", mod},
		{"v3 with /v2", "v2.4.0", "feat!: x", mod + "/v2"},
		{"/v2 before v2", "v1.4.0", "fix: x", mod + "/v2"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if v, err := next(c.last, c.subject, "2.0", "2.0", c.module); err == nil {
				t.Fatalf("got %s, want an error", v)
			}
		})
	}
}

func TestProtocolVersion(t *testing.T) {
	src := "package wire\n\n// x\nconst ProtocolVersion = \"2.13\"\n"
	if got, err := protocolVersion(src); err != nil || got != "2.13" {
		t.Fatalf("got %q, %v", got, err)
	}
	if _, err := protocolVersion("package wire\n"); err == nil {
		t.Fatal("want an error when there is no ProtocolVersion")
	}
}

func TestModulePath(t *testing.T) {
	if got, err := modulePath("module github.com/awojtas/agentbus/v2\n\ngo 1.27.2\n"); err != nil || got != "github.com/awojtas/agentbus/v2" {
		t.Fatalf("got %q, %v", got, err)
	}
}
