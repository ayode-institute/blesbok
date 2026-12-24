// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package records

// FormatMarker names the per-run file that records the legacy projection
// format declaration; existing raw runs retain it for layout compatibility.
const FormatMarker = "projection-format.json"

// FormatMarkerContents is the exact marker this build writes.
const FormatMarkerContents = `{"schemaVersion":1,"owner":"blesbok","projectionVersion":1}` + "\n"
