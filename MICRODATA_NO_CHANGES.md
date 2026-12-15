1. Faglige valg

1.1. Units and temporality
The most fundamental change is introducing different units and temporalities depending on the origin of the variable.

|Variable category |	Identifier |	Temporality |	START |	STOP|
|---|---|---|---|---|
|First-class variables |	utd_hendelse_id	| FIXED	| NULL |	NULL|
|Derived event variables |	utd_hendelse_id	| FIXED	| NULL |	NULL|
|Derived person variables |	fnr |	| FIXED	| NULL |	NULL |
|Highest education (utd_hoeyeste dataset) |	fnr	| EVENT	| 1 October of education year	|Day before next observation|
|Parental education (utd_foreldres_utdnivaa dataset)|	fnr	| STATUS| 	Shared reference date|	Shared reference date|


The following decisions have been made on this branch:
- First-class variables become FIXED. Remove the existing START dates derived from utd_skoleaar_start (1 August), utd_aktivitet_slutt and uh_eksamen_dato.
- Derived event variables become FIXED. They previously inherited observation dates from their first dependency.
- Person-level variables use FNR as their identifier. A person-level value should occur once per person instead of being repeated across their education events.
- Date measures can themselves be FIXED. For example, vg_foerste_fullfoert_dato contains the completion date as its measure, while START and STOP remain empty.
- All MicroData datasets retain the same four-column structure, including typed DATE columns when START and STOP are empty.

1.2. Selection of available variables
On main, essentially all configured, non-outdated variables are registered as potential MicroData variables. Their actual availability is evaluated later.

We suggest the following selection rules (where inclusion in previous steps excludes the variable being selected from following steps):
- Include first-class variables listed in the configured datasets igang, avslutta and eksamen.
- Include variables from utd_hoeyeste and utd_foreldres_utdnivaa.
- Include derived event variables when derived_relevant_datasets contains at least one of igang, avslutta or eksamen.
- Include derived person variables when both conditions are satisfied:
  - derived_join_keys == ["snr"]
  - "utd_person" in derived_relevant_datasets
- Exclude variables starting with pers_, because NUDB does not own these variables.
- Exclude SNR columns, including snr, mor_snr and far_snr. Also exclude the connection to mor_fnr and far_fnr if created. NUDB does not "own" the connection between children and parents, only utilize it for creating utd_foreldres_utdnivaa.
- Exclude nudb_dataset_id.
- Continue excluding utd_hendelse_id as an ordinary measure. It is either only an ident in other measures, except for a special case on utd_hoeyeste where it is renamed utd_hendelse_id_utd_hoeyeste
- Make utd_aktivitet_slutt and uh_eksamen_dato available as ordinary measures. These were explicitly excluded on main.
- Retain the special utd_record_type variable.

I compared show_available_microdata_variables() on both revisions using the same installed version of nudb_config (2026.12.3).
	Main	Current branch
Registered MicroData variables	290	143
Newly registered names		3
Removed names		152

This is consistent with the "release plan" of microdata.no variables, and a consequence of more of "frittstående tabeller" having been added to the config recently.


The three new names are:
- utd_aktivitet_slutt
- uh_eksamen_dato
- utd_hendelse_id_utd_hoeyeste

These should not be added as measures as NUDB does not own the required data:
- mor_fnr
- far_fnr
- bof_eierforhold

1.3. Relationships between FNR, SNR and education events
- Introduce a reverse mapping from SNR to current FNR using snrkat.fnr_naa.
- Use the current FNR consistently as the identifier for person-level MicroData datasets.
- Omit person-level observations that cannot be mapped to a current FNR.
- Give MicroData("fnr") special handling:
  - Prefer the current FNR obtained through SNR.
  - Fall back to the originally reported FNR when a current FNR cannot be obtained.
  - Allow FNR to be constructed from datasets containing SNR but lacking an original FNR column.
- Avoid delivering internal SNR identifiers.
This affects both the population and linkage possibilities of the delivered data.

Worth revisiting:
- Whether reported-FNR fallback is appropriate for the fnr measure.
- Whether we should quantify or warn about observations lost through unsuccessful SNR-to-FNR mapping.
- Whether we can assume a unique current FNR per SNR and vice versa.


1.4. Highest education (utd_hoeyeste)
This is probably the largest individual change to the data model.

On main, variables such as utd_hoeyeste_nus2000 are constructed through the ordinary derive machinery. The existing derive function defaults to looking up highest education as of the current calendar year when no year column is supplied.

Instead of using existing derive function that defaults to looking up highest education as of the current calendar year.
Expose the historical observations from utd_hoeyeste directly with person as unit and temporality set from utd_hoeyeste_aar.
- Preserve the history of highest education for each person.
- Use FNR as the identifier.
- Use EVENT temporality.
- Construct START as 1 October of utd_hoeyeste_aar.
- Construct STOP as the day before the next START for the same SNR.
- Leave STOP empty for the last observation.
- Calculate all intervals before removing missing measures. (Producing gaps in time for unknown value in measures on rows of highest education.)
- Assume the underlying dataset contains one highest-education observation per person per education year. (Dont make additional effort to deduplicate for example)
- Introduce utd_hendelse_id_utd_hoeyeste as a special measure containing the original education event identifier.
- Give this linking variable the same identifier and temporality as the remaining highest-education variables.

For example:

| fnr |	utd_hoeyeste_nus2000 |	START|	STOP|
|---|---|---|---|
| A |	211111 |	2010-10-01 |	2013-09-30 |
| A |	411111 |	2013-10-01 |	2017-09-30 |
| A |	611111 |	2017-10-01 |	NULL |


The corresponding linking variable:

| fnr   |	utd_hendelse_id_utd_hoeyeste |	START |	STOP |
|---|---|---|---|
| A     |	123 |	2010-10-01 |	2013-09-30|
| A     |	456 |	2013-10-01 |	2017-09-30|
| A     |	789 |	2017-10-01	| NULL|


This allows consumers to determine which education event represented the person's highest education during a given period and retrieve additional information about that event.

Worth revisiting:
- Whether 1 October is the correct effective date.
- Whether interval calculation should partition by SNR or mapped FNR. The branch currently partitions by SNR before mapping.
- Whether identical education values in consecutive periods should remain separate.


1.5. Parental education (utd_foreldres_utdnivaa)
- Retrieve measures directly from utd_foreldres_utdnivaa.
- Use the child's current FNR as the identifier.
- Use STATUS temporality.
- Calculate the reference date as:
make_date(MAX(utd_hoeyeste_aar::INTEGER), 10, 1)
- Set both START and STOP to this date.
- Preserve the existing underlying calculation of parental education at age 16.
- Include parental FNRs as measures through the mapping described above.
The reference date therefore describes the currency of the complete dataset. It is independent of the individual child's 16th birthday.

Worth revisiting:
- Whether the reference date should be based on the maximum observed education year, the available school years, or explicit publication metadata.
- Whether 1 October or 31 December best describes the observation.
- Whether using a separately loaded utd_hoeyeste to determine the reference date is appropriate when parental education comes from an independently baked dataset.


1.6. Handling variables available from multiple sources
The branch introduces a precedence order for variables that can be obtained in several ways.

From highest to lowest priority:
1. First-class variables from igang, avslutta and eksamen.
2. Variables from utd_hoeyeste.
3. Variables from utd_foreldres_utdnivaa.
4. Ordinary derived variables.
For example, utd_studieland, utd_klassetrinn and utd_datakilde remain FIXED event-level measures even though they also exist in utd_hoeyeste.

Consumers are expected to retrieve the ones that are sourced in utd_hoeyeste dataset through the linking variable utd_hendelse_id_utd_hoeyeste.

Worth revisiting: Some values are prepared or transformed during construction of utd_hoeyeste. Linking back to the original event can therefore possibly produce a different value from the one stored in the highest-education dataset?


1.7. Population used for derived variables
This is an important and slightly less visible change.
Derived event variables
On main:
- Construct a separate MicroData dataset for each dependency.
- FULL JOIN those datasets on utd_hendelse_id.
- Run the derive function on the resulting dataframe.
On the branch:
- Determine the relevant event datasets through derived_relevant_datasets.
- Resolve dependencies down to their underlying source columns.
- Read those columns directly from the relevant event datasets.
- Append the datasets using UNION ALL BY NAME.
- Run the existing derive function, allowing its decorators to resolve intermediate dependencies.
This can change the resulting population and values.

For example, on main, an event where every prerequisite measure is missing can disappear before the derive function is called. On the branch, the original event row is still present, and the derive function may produce a valid value such as False.
Derived person variables
- Construct the population from distinct, non-null SNRs across igang, avslutta and eksamen.
- Run the existing derive function against this population.
- Allow the derive decorators to retrieve the necessary source datasets.
- Map the resulting SNRs to current FNRs.
The population is therefore everyone represented by an SNR in the three education datasets, subject to successful derivation and FNR mapping.

Worth revisiting: Whether this is the intended population for every person-level variable, or whether the population should originate from utd_person or the individual derivation's source dataset.

1.8. Missing values and gaps
- Remove observations with missing measures across all variable categories.
- Treat both SQL NULL and floating-point NaN as missing.
- Preserve empty strings, zero and False.
- Keep completion and examination records with missing observation dates when extracting other FIXED measures.
- Calculate highest-education intervals before filtering missing measures, allowing gaps in the resulting history.
The ordering of the last operation is particularly important.
Year	Measure	START	STOP
2010	A	2010-10-01	2012-09-30
2012	NULL	2012-10-01	2015-09-30
2015	B	2015-10-01	NULL


After filtering, the period between October 2012 and September 2015 remains uncovered. Value A does not extend into that period.

On main, first-class variables already excluded SQL NULL measures. The branch extends and standardises this behaviour for derived variables and physical NaN values.
1.9. Duplicate handling and identifier validation
- Deduplicate identical FIXED person observations and parental STATUS observations.
- Raise an error if multiple conflicting observations remain for the same FNR in these datasets.
- Retain multiple historical observations for highest education.
- Require non-null utd_hendelse_id only for datasets and variables that depend on it.

For highest education, only the special linking measure requires valid event identifiers.


1.11. CSV delivery
- Introduce MicroData.to_csv().
- Prefix measure names with nudb_ during CSV export. Both as measure-column names and as name on csv.
- Preserve the existing identifier and temporal column names.
- Omit the pandas index by default.
This naming convention applies only to CSV output. The dataframe retains its original variable names.


2. Technical implementation choices

2.1. Registration at package initialization versus runtime creation
Both main and the current branch register MicroData generators during package initialization. Both still create the actual datasets on demand.

I verified this by importing both revisions in separate Python processes and inspecting the DuckDB database.
Operation	Main — created relations	Branch — created relations
Import package	0	0
show_available_microdata_variables()	0	0
MicroData("nus2000", attach_using_init=False)	0	0


The distinction is in how the generators are determined.

On main:
- Construct FIRST_CLASS_VARIABLES and DERIVE_VARIABLES from settings.variables.
- Register a generator for each candidate variable.
- Check actual source-column availability at runtime.
- Cache the combined available source columns in AVAILABLE_VARIABLES.

On the branch:
- Build a central generator registry using settings.datasets and settings.variables.
- Determine variable category, eligibility, relevant datasets and source precedence during initialization.
- Register generators for the selected variables.
- Still inspect actual source columns when constructing first-class datasets.
- Remove the global AVAILABLE_VARIABLES cache.
The branch therefore moves more selection logic into initialization. It does not eagerly construct all the views.

Recommendation: We can preserve the existing registration structure on main if preferred. Introducing a separate registry module is an implementation choice.

2.2. Views versus materialized tables
The general approach of materializing pandas-derived variables as DuckDB tables already exists on main.

Notable new choices are:
- Materializing parental education measures individually.
- Creating a shared highest-education interval view.
- Creating a shared reverse SNR-to-FNR mapping view.
- Reusing initialized datasets through the existing NudbData caching mechanism.


2.3. Dependency resolution
The branch replaces recursive construction of MicroData dependencies with direct source extraction and the existing derive decorators.

This is a substantial architectural change.

Potential advantages:
- Fewer intermediate MicroData datasets.
- Fewer joins on utd_hendelse_id.
- Ability to derive variables whose prerequisites are excluded from public MicroData delivery.
- More direct reuse of existing derivation machinery.
Potential disadvantages:
- Different handling of missing prerequisite values.
- Larger source dataframes passed into pandas.
- Repeated derivation of shared prerequisites.
- Less reuse of previously constructed MicroData dependencies.
- Additional reliance on accurate dependency metadata in nudb_config.
Recommendation: Evaluate this as an independent change with output comparisons and performance measurements. It is one of the largest departures from the original implementation.

These structural changes can be reconsidered independently. The underlying business requirements do not require this exact module layout.
2.5. Other changes
- Remove a logger.critical(df) statement from uh_erbachelor_fullfoert.
- Improve error messages for unrecognized MicroData variables.
- Add regression tests for the new behaviour.
