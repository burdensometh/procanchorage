package runtime

import (
	"bytes"
	"os"
	"testing"
)

func TestLinuxBirthEvidence(t *testing.T) {
	inspector, err := LinuxInspector()
	if err != nil {
		t.Fatal(err)
	}
	observation, err := inspector.Read(os.Getpid())
	if err != nil || !observation.Identity.Valid() || !observation.Alive() || observation.Parent != os.Getppid() {
		t.Fatalf("observed %+v, %v", observation, err)
	}
	mismatch := observation.Identity
	mismatch.StartTicks++
	if alive, err := inspector.Matches(mismatch); err != nil || alive {
		t.Fatalf("different birth was treated as active: %t, %v", alive, err)
	}
}

func TestBoundedChildLog(t *testing.T) {
	logs := NewLogs()
	buffer := logs.Allocate("fixture", 5)
	payload := bytes.Repeat([]byte{'a'}, LogBytes)
	buffer.Write(payload)
	buffer.Write([]byte("end"))
	page, err := logs.Page("fixture", 5, 0)
	if err != nil || page.First != 3 || !page.Lost || len(page.Data) != LogBytes || !bytes.HasSuffix(page.Data, []byte("end")) {
		t.Fatalf("unexpected page metadata: start=%d next=%d lost=%t len=%d, %v",
			page.First, page.Next, page.Lost, len(page.Data), err)
	}
}
