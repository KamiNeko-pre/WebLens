package probe

import "testing"

func TestSummarizeJSONExpandsNestedPathsAndSPAModuleShell(t *testing.T) {
	raw := []byte(`{
		"data": [
			{
				"id": "model-1",
				"pricing": {"prompt": "0.00000015", "completion": "0.0000006"},
				"vulnerabilities": [{"first_patched_version": "2.2.10", "package": {"name": "containerd"}}]
			}
		]
	}`)
	sum, err := SummarizeJSON(raw)
	if err != nil {
		t.Fatal(err)
	}
	if sum.Fields["/pricing/prompt"] != "string" || sum.SampleRow["/pricing/prompt"] != "0.00000015" {
		t.Fatalf("expected nested /pricing/prompt expanded in Fields and SampleRow, got fields=%+v sample=%+v", sum.Fields, sum.SampleRow)
	}
	if sum.Fields["/vulnerabilities/0/first_patched_version"] != "string" || sum.SampleRow["/vulnerabilities/0/first_patched_version"] != "2.2.10" {
		t.Fatalf("expected nested /vulnerabilities/0/first_patched_version expanded, got fields=%+v sample=%+v", sum.Fields, sum.SampleRow)
	}

	// Empty module/Angular SPA shell should be recognized as spaShell=true.
	_, isSPA := ExtractDOMSummary(`<html><body><app-root></app-root><script type="module" src="/main.js"></script></body></html>`)
	if !isSPA {
		t.Fatal("expected empty <app-root> module shell to be detected as SPA shell")
	}
}
