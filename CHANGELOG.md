# Changelog

## [0.3.1]

- Built on plugin SDK 0.23.0, for Trunk Recorder Pro 0.7.0. The actions and variables passed to
  the script are the same; it still runs on 0.6.x.

## [0.3.0]

- **For Trunk Recorder Pro 0.6.0 and later**, whose plugin messages changed (plugin SDK 0.19.0):
  built on plugin SDK 0.20.0, so a newer recorder's new names (a system kind, an event a radio
  sends) read as unknown rather than stopping the plugin. For 0.4.0–0.5.3, stay on 0.2.0.
- What a radio did now comes as the SDK's `UnitWhat`: the actions passed to the script are the
  same. A private call, a position, an alias, and what a newer recorder tells that this build
  doesn't know run nothing, as Trunk Recorder had no action for them.
- A recorded call heard only on a site the plugin is off for now reaches it (0.6.0 sends a call by
  its system), and is counted **Skipped**.
- CI: `check_manifest.py` from the plugin template (every SDK topic, and `wav` among audio formats).

## [0.2.0]

- **A script for each site.** A system with several sites has a row for each on its card, where a
  site can set **Script**, **Working folder**, **Actions** and **Timeout** again (empty: the
  system's). Each event goes by its site: a unit event by the site whose control channel told it,
  a call's radios by the site that had the call first, a recorded call by the site of its kept
  copy. A call from a site the plugin is off for runs nothing.
- **`shortName` is the site's name on a system with several sites**, as when each site was a
  system of its own in Trunk Recorder. A system of one site, and a conventional system, still pass
  the system's short name.
- The script gets `TR_SHORT_NAME`, `TR_SYSTEM_ID`, `TR_SITE` and `TR_SITE_ID` in its environment.
- **Upgrading:** a system's settings are now its own (the plugin's per-system settings) rather
  than overrides of the plugin's. A Script, Working folder, Actions or Timeout a system set with
  0.1.2 or 0.1.3 is ignored, and its card offers **Remove**: set it again under the system's
  Unit script settings. The plugin's own settings carry over unchanged.

## [0.1.3]

- **The card reports on every recorded call, like other plugins**: Sent, Skipped, Last result,
  Last success, age at delivery and the per-minute bars now move. The plugin takes recorded calls
  (`call.concluded`) for this and reports on each as it is recorded: Sent when the system runs the
  script for `call`, Skipped when it doesn't. It never holds a call's files back.
- The plugin's own figures are named for what they count: **script runs**, **script failures**,
  **timed out**, **dropped** (script failures are no longer called "failed", which the card now
  uses for calls).

## [0.1.2]

- **A system can set Script, Working folder, Actions and Timeout again for itself** on
  Trunk Recorder Pro 0.4.0 and later. Since plugin SDK 0.13.0 a system's card offers only the
  settings its plugin names (`system_overrides`), and overrides of others are ignored, so without
  this the per-system script stopped working. **Systems** and **Include conventional systems**
  stay whole-recorder settings.
- Built on plugin SDK 0.14.0 (was 0.10.0).
- Tests: a system's own Actions are used, and every setting offered to a system exists.

## [0.1.1]

- **Conventional systems are left out by default**, as Trunk Recorder's per-system `unitScript`
  was: **Include conventional systems** runs the script for them too (`call` only).
- **Systems**: tick which systems run the script (none ticked: every trunked system).
- **The plugin's card has figures**: runs, failures, timeouts, drops, runs waiting, run time, and
  the last success and error.

## [0.1.0]

- First release: runs a Trunk Recorder-style `unitScript`
  (`<script> <shortName> <radioID> <action> <talkgroup>`) for registrations, affiliations,
  locations, other unit events and the radios heard on calls.
