#!/bin/sh
# Builds a CycloneDX VEX document for Dependency-Track from a BOM exported by
# Dependency-Track ("Export BOM with vulnerabilities"), mirroring the
# assessments in .cargo/audit.toml and .trivyignore.yaml.
#
# Dependency-Track identifies components by internal UUIDs that differ per
# project version, so regenerate the VEX from a fresh export for each one:
#
#   dev/vex.sh bom.json > vex.json
#
# Then upload vex.json in the project's "Upload VEX" dialog. Only findings
# listed in ASSESSMENTS below are included; anything new stays untriaged.
# Remove entries together with the matching audit.toml / .trivyignore.yaml
# entries once rumqttc drops or bumps the affected crates.
set -eu

[ $# -eq 1 ] || { echo "usage: $0 <dependency-track-bom.json>" >&2; exit 2; }

ASSESSMENTS='{
  "pkg:cargo/rustls-webpki@0.102.8": {
    "ids": ["RUSTSEC-2026-0049", "GHSA-pwjx-qhcg-rvj4",
            "RUSTSEC-2026-0098", "GHSA-965h-392x-2mh5",
            "RUSTSEC-2026-0099", "GHSA-xgp8-3hg3-c2mh",
            "RUSTSEC-2026-0104", "GHSA-82j2-j2ch-gfr8",
            "RUSTSEC-2026-0382"],
    "analysis": {
      "state": "not_affected",
      "justification": "code_not_reachable",
      "response": ["update"],
      "detail": "rustls-webpki 0.102.8 is a dependency of rumqttc 0.25.1, which only uses its webpki::Error type for a TlsError variant (rumqttc src/tls.rs). No certificate is verified with it: verification runs through rustls 0.23 and rustls-webpki 0.103.16, which are patched for these advisories. The gateway does not use CRLs. Remove once rumqttc drops or bumps rustls-webpki."
    }
  },
  "pkg:cargo/rustls-pemfile@2.2.0": {
    "ids": ["RUSTSEC-2025-0134"],
    "analysis": {
      "state": "not_affected",
      "justification": "code_not_reachable",
      "response": ["update"],
      "detail": "Unmaintained-crate notice, no known vulnerability. Used by rumqttc 0.25.1 only to parse the PEM CA certificate and client certificate/key from the local configuration, which are not attacker-controlled. Remove once rumqttc moves to rustls-pki-types PEM parsing."
    }
  }
}'

jq --argjson a "$ASSESSMENTS" '
  # bom-ref -> purl of the components in this export
  (reduce .components[] as $c ({}; .[$c["bom-ref"]] = $c.purl)) as $purls
  | .components as $components
  | {
      bomFormat: "CycloneDX",
      specVersion: "1.5",
      version: 1,
      metadata: { timestamp: (now | todate), component: .metadata.component },
      vulnerabilities: [
        .vulnerabilities[]
        | . as $v
        | (.affects | map(select($a[$purls[.ref]].ids // [] | index($v.id)))) as $hit
        | select($hit | length > 0)
        | {
            id, source,
            analysis: $a[$purls[$hit[0].ref]].analysis,
            affects: $hit
          }
      ]
    }
  # Dependency-Track resolves affects[].ref against the VEX document itself
  # (metadata.component or components[]) and then matches that component to
  # the project by its identity (purl, name, version), so the referenced
  # components must be included.
  | ([.vulnerabilities[].affects[].ref] | unique) as $refs
  | .components = [
      $components[]
      | select(.["bom-ref"] as $r | $refs | index($r))
      | {type, "bom-ref", name, version, purl}
    ]
' "$1"
