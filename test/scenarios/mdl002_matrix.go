// Owner of the frame: Fića. Owner of each row: the owner of its hook
// (docs/tim/fica.md, "Failpoint okvir"): Paja wal.*, memtable.*,
// rotation.*; Dimi sstable.*, scan.*; Mita manifest.*, flush.*,
// compaction.*; Boki recovery.*.
//
// mdl002_matrix.go is the CRASH and IO_ERROR oracle matrix of CP1-MDL-002
// (spec §29.6). Logical and Physical quote the spec's columns; Reach,
// the operations, and the check lists are the campaign's PROPOSAL of how
// to reach each boundary and how to prove the physical outcome (DESIGN.md,
// "CP1-MDL-002"; awaiting the agreement of the row's owner). An owner
// changes only their own rows: the reaching operation in ops, the checks
// in crash/recovery/repeat (names from mdl002_checks.go), or a new check
// added there. The rows never decide the logical outcome: that comes from
// classifyMutation and the candidate model, derived before recovery
// (spec §29.6: "Isti model" is the exact candidate model).

package scenarios

import "math/rand/v2"

// matrixRow is one row of the CRASH or IO_ERROR matrix.
type matrixRow struct {
	Hook   string `json:"hook"`
	Action string `json:"action"`
	Owner  string `json:"owner"`
	// Logical and Physical are the spec's required outcomes (CRASH: after
	// the final healthy start; IO_ERROR: immediate and after the restart
	// or retry).
	Logical  string `json:"logical"`
	Physical string `json:"physical"`
	// Reach is the proposed preparation and operation.
	Reach     string `json:"reach"`
	Agreement string `json:"agreement"`
	// ops are the operations that reach the hook; the plan picks one by
	// seed where several do.
	ops []string
	// crash: checks of the stopped directory after the crash against the
	// idle listing before arming. recovery: checks after the restart
	// reached READY. repeat: checks between the stopped directories of a
	// repeated recovery crash.
	crash, recovery, repeat []string
}

// ID is the row name used in the report.
func (r matrixRow) ID() string { return r.Action + ":" + r.Hook }

func (r matrixRow) operation(g *rand.Rand) string {
	if len(r.ops) == 1 {
		return r.ops[0]
	}
	return r.ops[g.IntN(len(r.ops))]
}

// Checks every CRASH row runs (mdl002_checks.go).
var (
	commonCrashChecks    = []string{chkInputsRetained, chkWALAppendOnly, chkWALBytes}
	commonRecoveryChecks = []string{chkNoRecoveryAppend, chkNextSequence, chkWALIDFresh, chkTableIDFresh,
		chkUnreferencedCleaned, chkManifestMonotonic}
)

func with(base []string, extra ...string) []string {
	return append(append([]string{}, base...), extra...)
}

// Agreement of an owner's rows: a proposal until the owner agrees, then
// "saglasan <owner>" (DESIGN.md "CP1-MDL-002"). The owner changes only the
// constant of their own rows.
const (
	agreePaja = "predlog, čeka saglasnost Paje"
	agreeDimi = "predlog, čeka saglasnost Dimija"
	agreeMita = "predlog, čeka saglasnost Mite"
	agreeBoki = "predlog, čeka saglasnost Bokija"
)

// crashRows is the CRASH matrix, one row per mandatory failpoint.
var crashRows = map[string]matrixRow{
	// --- Paja: mutations and WAL ---
	"wal.before-append": {Owner: "Paja", Agreement: agreePaja,
		Logical:  "Isti prethodni model; ciljna mutacija je odsutna.",
		Physical: "Ne postoji nijedan bajt njenog okvira; raniji WAL ostaje važeći.",
		Reach:    "afterHits potvrđenih mutacija bez filtera, pa ciljna PUT/DELETE; hook pre prvog upisa okvira",
		ops:      []string{opMutation},
		crash:    with(commonCrashChecks, chkManifestOld),
		recovery: with(commonRecoveryChecks, chkNoTornTail)},
	"wal.after-record-prefix": {Owner: "Paja", Agreement: agreePaja,
		Logical:  "Isti prethodni model; nepotpuni cilj je odsutan.",
		Physical: "Oporavak skraćuje tačno do početka ciljnog okvira i izvršava force popravke; raniji kompletni okviri su nepromenjeni.",
		Reach:    "ciljni PUT filtriran po requestId, prefixBytes iz plana (presek u zaglavlju ili iza njega), okvir duži od preseka",
		ops:      []string{opMutation},
		crash:    with(commonCrashChecks, chkManifestOld, chkPrefixEvidence),
		recovery: with(commonRecoveryChecks, chkTornTailTruncated)},
	"wal.after-append.before-sync": {Owner: "Paja", Agreement: agreePaja,
		Logical:  "Tačno jedan od dva kompletna kandidata: cilj odsutan ili potpuno primenjen.",
		Physical: "Nema delimične vrednosti ili izmišljenog oštećenja; sledeći redni broj premašuje svaki zadržani kompletan okvir.",
		Reach:    "afterHits potvrđenih mutacija bez filtera, pa ciljna PUT/DELETE; ceo okvir upisan, Sync nije pozvan",
		ops:      []string{opMutation},
		crash:    with(commonCrashChecks, chkManifestOld),
		recovery: with(commonRecoveryChecks, chkNoTornTail)},
	"wal.after-sync.before-memtable": {Owner: "Paja", Agreement: agreePaja,
		Logical:  "Cilj je potpuno primenjen uprkos odsustvu odgovora.",
		Physical: "Sinhronizovani okvir ponovo se primenjuje bez dopisivanja kopije oporavka.",
		Reach:    "afterHits potvrđenih mutacija bez filtera, pa ciljna PUT/DELETE",
		ops:      []string{opMutation},
		crash:    with(commonCrashChecks, chkManifestOld),
		recovery: with(commonRecoveryChecks, chkReplayed, chkNoTornTail)},
	"memtable.after-apply.before-response": {Owner: "Paja", Agreement: agreePaja,
		Logical:  "Cilj je potpuno primenjen uprkos odsustvu odgovora.",
		Physical: "Postojeći sinhronizovani okvir ostaje njegov trajni merodavni izvor; restart ne sme da ga poništi.",
		Reach:    "afterHits potvrđenih mutacija bez filtera, pa ciljna PUT/DELETE",
		ops:      []string{opMutation},
		crash:    with(commonCrashChecks, chkManifestOld),
		recovery: with(commonRecoveryChecks, chkReplayed, chkNoTornTail)},
	// --- Paja: rotation ---
	"rotation.after-new-wal-sync.before-switch": {Owner: "Paja", Agreement: agreePaja,
		Logical:  "Isti potvrđeni model.",
		Physical: "Stari aktivni WAL i dalje štiti svoju MemTable; kompletan prazan novi segment bezbedno se klasifikuje i njegov ID se nikada ne koristi ponovo.",
		Reach:    "PUT-ovi dok status ne pokaže activeMemtable.rotationRequired=true bez nepromenljive, pa ciljni PUT koji izvršava rotaciju pre dodele sequence (CLAUDE.md §11)",
		ops:      []string{opRotation},
		crash:    with(commonCrashChecks, chkManifestOld, chkRotationNewSegment),
		recovery: with(commonRecoveryChecks, chkNoTornTail)},
	"rotation.after-switch.before-flush": {Owner: "Paja", Agreement: agreePaja,
		Logical:  "Isti potvrđeni model preko obe generacije.",
		Physical: "Oporavak ponovo primenjuje svaki nepokriven zapis stare generacije, bezbedno klasifikuje novi segment i stvara nov aktivni par.",
		Reach:    "kao gore; pad posle zamene para, pre predaje flush-u",
		ops:      []string{opRotation},
		crash:    with(commonCrashChecks, chkManifestOld, chkRotationNewSegment),
		recovery: with(commonRecoveryChecks, chkReplayed, chkNoTornTail)},
	// --- Dimi: scan and SSTable finalization ---
	"scan.after-snapshot.before-merge": {Owner: "Dimi", Agreement: agreeDimi,
		Logical:  "Model baze pre pada je nepromenjen; prekinuto čitanje ne stvara mutaciju.",
		Physical: "Oporavak obavlja normalnu validaciju i dostiže spremnost; nijedan fajl ne postaje merodavan samo zato što ga je skeniranje držalo.",
		Reach:    "SCAN celog prostora ključeva filtriran po requestId",
		ops:      []string{opScan},
		crash:    with(commonCrashChecks, chkManifestOld),
		recovery: with(commonRecoveryChecks, chkNoTornTail)},
	"sstable.after-write.before-sync": {Owner: "Dimi", Agreement: agreeDimi,
		Logical:  "Isti model zaštićen starim WAL-om ili compaction ulazima.",
		Physical: "Nepotpun/nesinhronizovan privremeni izlaz nikada se ne referencira i uklanja se.",
		Reach:    "ručni flush neprazne MemTable ili ručni compaction 2–3 tabele (po seed-u)",
		ops:      []string{opFlush, opCompact},
		crash:    with(commonCrashChecks, chkManifestOld, chkTempSSTablePresent),
		recovery: commonRecoveryChecks},
	"sstable.after-sync.before-rename": {Owner: "Dimi", Agreement: agreeDimi,
		Logical:  "Isti model zaštićen starim merodavnim stanjem.",
		Physical: "Sinhronizovan privremeni izlaz ostaje nemerodavan i uklanja se.",
		Reach:    "ručni flush ili ručni compaction (po seed-u)",
		ops:      []string{opFlush, opCompact},
		crash:    with(commonCrashChecks, chkManifestOld, chkTempSSTablePresent),
		recovery: commonRecoveryChecks},
	"sstable.after-rename.before-directory-sync": {Owner: "Dimi", Agreement: agreeDimi,
		Logical:  "Isti model zaštićen starim merodavnim stanjem.",
		Physical: "Konačno ime izlaza sme biti prisutno ili odsutno; ako je prisutno, predstavlja nereferencirani orphan. Nijedan manifest ne sme zavisiti od njega.",
		Reach:    "ručni flush ili ručni compaction (po seed-u)",
		ops:      []string{opFlush, opCompact},
		crash:    with(commonCrashChecks, chkManifestOld),
		recovery: commonRecoveryChecks},
	// --- Mita: manifest, flush, compaction ---
	"manifest.after-temp-sync.before-rename": {Owner: "Mita", Agreement: agreeMita,
		Logical:  "Isti model pod starim manifestom.",
		Physical: "Stari MANIFEST.json ostaje merodavan; kompletan privremeni kandidat i nereferencirani izlaz služe samo za čišćenje.",
		Reach:    "ručni flush ili ručni compaction (po seed-u)",
		ops:      []string{opFlush, opCompact},
		crash:    with(commonCrashChecks, chkManifestOld, chkTempManifestPresent, chkOrphanSSTablePresent),
		recovery: commonRecoveryChecks},
	"manifest.after-rename.before-directory-sync": {Owner: "Mita", Agreement: agreeMita,
		Logical:  "Isti logički model pod kompletnim starim ili kompletnim novim manifestom.",
		Physical: "Nijedan ulaz nije obrisan; oporavak prihvata tačno jednu kompletnu generaciju i klasifikuje fajlove prema tom izboru.",
		Reach:    "ručni flush ili ručni compaction (po seed-u)",
		ops:      []string{opFlush, opCompact},
		crash:    with(commonCrashChecks, chkManifestOldOrNew),
		recovery: commonRecoveryChecks},
	"flush.after-sstable-finalize.before-manifest": {Owner: "Mita", Agreement: agreeMita,
		Logical:  "Isti model oporavljen kroz merodavnost starog WAL-a.",
		Physical: "Finalizovana SSTable je orphan; stari manifest/high-water ostaju nepromenjeni.",
		Reach:    "ručni flush neprazne MemTable",
		ops:      []string{opFlush},
		crash:    with(commonCrashChecks, chkManifestOld, chkOrphanSSTablePresent),
		recovery: with(commonRecoveryChecks, chkReplayed)},
	"flush.after-manifest-publish.before-wal-delete": {Owner: "Mita", Agreement: agreeMita,
		Logical:  "Isti model kroz novoobjavljenu tabelu.",
		Physical: "Novi manifest/high-water su merodavni; pokriveni zaostali WAL preskače se i kasnije čisti.",
		Reach:    "ručni flush neprazne MemTable",
		ops:      []string{opFlush},
		crash:    with(commonCrashChecks, chkManifestNewFlush),
		recovery: with(commonRecoveryChecks, chkReplaySkipsCovered)},
	"compaction.after-selection.before-output": {Owner: "Mita", Agreement: agreeMita,
		Logical:  "Isti model kroz sve izabrane stare ulaze.",
		Physical: "Nijedna zamena nije objavljena; rezervisani ID sme biti preskočen, ali izabrani ulazi ostaju referencirani.",
		Reach:    "ručni compaction 2–3 objavljene tabele",
		ops:      []string{opCompact},
		crash:    with(commonCrashChecks, chkManifestOld),
		recovery: commonRecoveryChecks},
	"compaction.after-output-finalize.before-manifest": {Owner: "Mita", Agreement: agreeMita,
		Logical:  "Isti model kroz izabrane stare ulaze.",
		Physical: "Konačni izlaz je orphan; stari manifest ostaje merodavan.",
		Reach:    "ručni compaction 2–3 objavljene tabele",
		ops:      []string{opCompact},
		crash:    with(commonCrashChecks, chkManifestOld, chkOrphanSSTablePresent),
		recovery: commonRecoveryChecks},
	"compaction.after-manifest-publish.before-input-delete": {Owner: "Mita", Agreement: agreeMita,
		Logical:  "Isti model kroz novi izlaz.",
		Physical: "Novi manifest je merodavan; stari izabrani ulazi su nereferencirani fajlovi samo za čišćenje.",
		Reach:    "ručni compaction 2–3 objavljene tabele",
		ops:      []string{opCompact},
		crash:    with(commonCrashChecks, chkManifestNewCompaction, chkOrphanSSTablePresent),
		recovery: commonRecoveryChecks},
	// --- Boki: recovery (bootstrap rules, spec §26.3) ---
	"recovery.after-manifest-load": {Owner: "Boki", Agreement: agreeBoki,
		Logical:  "Isti konačni model kao pri oporavku bez pada.",
		Physical: "Čvor nikada ne prijavljuje spremnost tokom prekinutog pokretanja; sledeće pokretanje sme ponoviti klasifikaciju prema istom manifestu.",
		Reach:    "nepotvrđenih zapisa nema; SIGKILL u mirovanju posle nepokrivenih PUT-ova, pa recovery-repeats startova sa bootstrap CRASH pravilom",
		ops:      []string{opRestart},
		// The hook comes right after recovery step 3, before cleanup, replay
		// and the new segment, and recoveryStep always leaves at least one
		// unflushed PUT, so the final healthy start must replay it.
		recovery: with(commonRecoveryChecks, chkReplayed, chkNoTornTail),
		repeat:   []string{chkRecoveryNeverReady, chkRecoveryFilesUnchanged, chkRecoveryManifestUnchanged}},
	"recovery.after-wal-tail-truncate": {Owner: "Boki", Agreement: agreeBoki,
		Logical:  "Isti konačni model kao pri oporavku bez pada; nepotpuna mutacija ostaje odsutna.",
		Physical: "Popravljeni kraj već je trajan; sledeće pokretanje ne odseca još jedan kompletan okvir.",
		Reach:    "prvo wal.after-record-prefix CRASH ostavi nepotpun kraj (cilj odsutan), pa recovery-repeats startova sa bootstrap CRASH pravilom; hook se dostiže i kad nema šta da se odseče (CLAUDE.md §11, pitanje 3)",
		ops:      []string{opRestart},
		recovery: with(commonRecoveryChecks, chkNoTornTail),
		repeat:   []string{chkRecoveryNeverReady, chkTailTruncatedExactly, chkRecoveryWALNoAppend, chkRecoveryManifestUnchanged}},
	"recovery.after-wal-replay.before-ready": {Owner: "Boki", Agreement: agreeBoki,
		Logical:  "Isti konačni model kao pri oporavku bez pada.",
		Physical: "Ponovo primenjeni zapisi nisu dopisani kao novi WAL okviri; drugo pokretanje sme ih ponovo primeniti i samo kompletan oporavak prijavljuje spremnost.",
		Reach:    "SIGKILL u mirovanju posle nepokrivenih PUT-ova, pa recovery-repeats startova sa bootstrap CRASH pravilom",
		ops:      []string{opRestart},
		recovery: with(commonRecoveryChecks, chkReplayed, chkNoTornTail),
		repeat:   []string{chkRecoveryNeverReady, chkRecoveryWALNoAppend, chkRecoveryManifestUnchanged}},
}

// ioRows is the IO_ERROR matrix, one row per mapping of spec §26.1.
// Logical is the "immediate" column, Physical the "after restart/retry"
// column. The checks run: crash = on the stopped directory after the
// process is stopped; recovery = after the restart.
var ioRows = map[string]matrixRow{
	"wal.before-append": {Owner: "Paja", Agreement: agreePaja,
		Logical:  "Mutacija ne dobija uspeh, ne dopisuje ciljni bajt i put upisa postaje FAILED.",
		Physical: "Prethodni model je tačan; cilj je odsutan.",
		Reach:    "PUT filtriran po requestId → 500 STORAGE_IO, FAILED, javni zahtevi 503; SIGKILL; restart",
		ops:      []string{opMutation},
		crash:    with(commonCrashChecks, chkManifestOld),
		recovery: with(commonRecoveryChecks, chkNoTornTail)},
	"wal.after-record-prefix": {Owner: "Paja", Agreement: agreePaja,
		Logical:  "Mutacija ne dobija uspeh, strogi prefiks ostaje i put upisa postaje FAILED.",
		Physical: "Izvršava se popravka tačnog prefiksa; prethodni model je tačan i cilj je odsutan.",
		Reach:    "PUT filtriran po requestId sa prefixBytes iz plana → 500, FAILED (živi proces ne odseca, CLAUDE.md §10-B7); SIGKILL; restart",
		ops:      []string{opMutation},
		crash:    with(commonCrashChecks, chkManifestOld, chkPrefixEvidence),
		recovery: with(commonRecoveryChecks, chkTornTailTruncated)},
	"wal.after-append.before-sync": {Owner: "Paja", Agreement: agreePaja,
		Logical:  "Mutacija ne dobija uspeh ni vidljivost i put upisa postaje FAILED.",
		Physical: "Prihvata se tačno odsutan ili potpuno prisutan cilj; ranije potvrđene operacije ostaju.",
		Reach:    "PUT filtriran po requestId → 500, FAILED, cilj nije vidljiv (javni zahtevi 503); SIGKILL; restart",
		ops:      []string{opMutation},
		crash:    with(commonCrashChecks, chkManifestOld),
		recovery: with(commonRecoveryChecks, chkNoTornTail)},
	"sstable.after-write.before-sync": {Owner: "Dimi", Agreement: agreeDimi,
		Logical:  "Održavanje vraća neuspeh i ne objavljuje manifest.",
		Physical: "Stari merodavni izvor rekonstruiše tačan model; privremeni izlaz uklanja se i kasniji ponovni pokušaj može uspeti.",
		Reach:    "ručni flush ili compaction (po seed-u) → 500 STORAGE_IO, ostaje READY (CLAUDE.md §11); direktan ponovni pokušaj; SIGKILL; restart",
		ops:      []string{opFlush, opCompact},
		crash:    []string{chkInputsRetained, chkWALAppendOnly, chkManifestOld},
		recovery: commonRecoveryChecks},
	"sstable.after-sync.before-rename": {Owner: "Dimi", Agreement: agreeDimi,
		Logical:  "Održavanje vraća neuspeh i ne objavljuje manifest.",
		Physical: "Sinhronizovan privremeni izlaz je nemerodavan; stari model ostaje tačan i ponovni pokušaj sme koristiti nov ID bez sudara.",
		Reach:    "kao gore",
		ops:      []string{opFlush, opCompact},
		crash:    []string{chkInputsRetained, chkWALAppendOnly, chkManifestOld},
		recovery: commonRecoveryChecks},
	"sstable.after-rename.before-directory-sync": {Owner: "Dimi", Agreement: agreeDimi,
		Logical:  "Održavanje vraća neuspeh, ne objavljuje manifest i ne briše nijedan zaštitni ulaz.",
		Physical: "Stari model ostaje tačan; vidljiv konačni izlaz je orphan. Prihvata se dokumentovana politika ostanka u spremnom stanju ili restarta.",
		Reach:    "kao gore; politika tima: ostaje READY (CLAUDE.md §11)",
		ops:      []string{opFlush, opCompact},
		crash:    []string{chkInputsRetained, chkWALAppendOnly, chkManifestOld},
		recovery: commonRecoveryChecks},
	"manifest.after-temp-sync.before-rename": {Owner: "Mita", Agreement: agreeMita,
		Logical:  "Održavanje vraća neuspeh; stari konačni manifest i svaki zaštitni ulaz ostaju merodavni.",
		Physical: "Privremeni kandidat/izlaz služi samo čišćenju; dokumentovan direktan ponovni pokušaj ili restart-pa-ponovni-pokušaj dostiže isti model.",
		Reach:    "kao gore; direktan ponovni pokušaj (CLAUDE.md §11)",
		ops:      []string{opFlush, opCompact},
		crash:    []string{chkInputsRetained, chkWALAppendOnly, chkManifestOld},
		recovery: commonRecoveryChecks},
	"manifest.after-rename.before-directory-sync": {Owner: "Mita", Agreement: agreeMita,
		Logical:  "Održavanje vraća neuspeh, prelazi u FAILED i ne briše nijedan ulaz.",
		Physical: "Restart vidi tačno kompletan stari ili kompletan novi manifest; oba daju isti logički model pre ponovnog pokušaja/čišćenja.",
		Reach:    "ručni flush ili compaction (po seed-u) → 500, FAILED; SIGKILL; restart; ponovni pokušaj",
		ops:      []string{opFlush, opCompact},
		crash:    with(commonCrashChecks, chkManifestOldOrNew),
		recovery: commonRecoveryChecks},
}

func init() {
	for hook, r := range crashRows {
		r.Hook, r.Action = hook, "CRASH"
		crashRows[hook] = r
	}
	for hook, r := range ioRows {
		r.Hook, r.Action = hook, "IO_ERROR"
		ioRows[hook] = r
	}
}
