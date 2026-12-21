# Kontrol af synopsen "Den sidste konsol"

Emre Altintas og Justin A. K. Jørgensen

## Kort fortalt

Vi har kørt alle eksperimenter fra synopsen igen mod en rigtig PostgreSQL-server. Alle tal og fejlkoder i synopsen passer, og resultaterne var ens hver gang. Der er ingen fejl at rette i tallene.

## Hvad vi brugte

- PostgreSQL 17.11 i Docker (to containere: primær og hot standby med streaming replication) på Windows 11.
- Synopsen blev oprindeligt kørt på version 16.15. Vi har ikke testet 16, kun 17.11.
- Scripts og rå resultater ligger i denne mappe. Kun forbindelser, porte og start/stop af servere er ændret i forhold til de første scripts.
- Del 1 kørte vi 10 gange. Del 2 kørte vi 10 gange, hver gang på et nyt par servere: 5 kørsler (main) og 5 kørsler (alt). Hvad der skiller dem ad, står under Del 2.
- Netværksbruddet i del 2 er lavet rigtigt med `docker network disconnect` mellem primær og standby.

## Del 1: én server

Alle 7 tests blev kørt 10 gange og gav det samme hver gang.

| Test                           | Forventet i synopsen                        | Faktisk       | Stabil |
| ------------------------------ | ------------------------------------------- | ------------- | ------ |
| Naiv, uden CHECK               | Lager -1, 2 ordrer                          | Som forventet | ja     |
| Naiv, med CHECK                | Fejl 23514, lager 0, 1 ordre                | Som forventet | ja     |
| Betinget UPDATE                | B venter, 0 rækker, lager 0, 1 ordre        | Som forventet | ja     |
| SELECT FOR UPDATE              | B venter, ser 0, lager 0, 1 ordre           | Som forventet | ja     |
| Repeatable Read                | Fejl 40001, retry læser 0, lager 0, 1 ordre | Som forventet | ja     |
| Serializable, læs og skriv     | Fejl 40001, retry læser 0, lager 0, 1 ordre | Som forventet | ja     |
| Serializable, kun indsæt ordre | Fejl 40001, lager 1, 1 ordre                | Som forventet | ja     |

Fejlbeskeder (ordret):

| Test                           | Fejlbesked, ordret                                                                       |
| ------------------------------ | ---------------------------------------------------------------------------------------- |
| Naiv, med CHECK                | `ERROR:  new row for relation "product" violates check constraint "product_stock_check"` |
| Repeatable Read                | `ERROR:  could not serialize access due to concurrent update`                            |
| Serializable, læs og skriv     | `ERROR:  could not serialize access due to concurrent update`                            |
| Serializable, kun indsæt ordre | `ERROR:  could not serialize access due to read/write dependencies among transactions`   |

Om timing: B ventede præcis 1,0 sekund i alle kørsler. Det er fordi scriptet selv holder A åben i 1 sekund. Vi har altså ikke testet tilfældig timing, kun et styret forløb.

## Del 2: to servere

| Test                 | Forventet i synopsen                  | Faktisk       | Kørsler | Stabil |
| -------------------- | ------------------------------------- | ------------- | ------- | ------ |
| Skrivning på standby | Fejl 25006                            | Som forventet | 10      | ja     |
| Replay på pause      | Standby 1, primær 0. Efter resume 0   | Som forventet | 10      | ja     |
| Synkron replikering  | Salget hænger, til standby er tilbage | Som forventet | 10      | ja     |
| Split brain          | 1 række hver, begge lager 0, 1 ordre  | Som forventet | 10      | ja     |

Skrivningen på standby gav `ERROR:  cannot execute UPDATE in a read-only transaction` (SQLSTATE 25006). De andre tre tests giver ingen fejlbesked.

Del 2 består af to serier med 5 kørsler hver. De kører de samme tests og adskiller sig på to punkter:

| Serie | Filer                                                  | Standby nede i synkron-testen (D4)                  | Promovering i split brain (D3) |
| ----- | ------------------------------------------------------ | --------------------------------------------------- | ------------------------------ |
| main  | `part2_main_run1.json` til `part2_main_run5.json`      | Standby-containeren stoppet med `docker stop`       | `pg_ctl promote`               |
| alt   | `part2_alt_run1.json` til `part2_alt_run5.json`        | Netværket afbrudt med `docker network disconnect`   | `pg_promote()`                 |

Filerne har felterne `d4_mode` (`stop` eller `partition`) og `promote_method` (`pg_ctl` eller `pg_promote`). Split brain-testen (D3) bruger i begge serier et netværksbrud mellem primær og standby. Alle 10 kørsler gav de samme resultater i D1, D2 og D3, og i D4 var salget ikke færdigt efter 5 sekunder i alle 10. `pg_promote()` returnerede `true` i alle 5 alt-kørsler. Den eneste måleværdi, der afviger mellem serierne, er den samlede tid i D4 (se nedenfor).

De 5 alt-filer er genkørt og gemt på ny, fordi de oprindelige filer ikke længere lå i `results\`.

Om synkron replikering: tiden før salget blev færdigt var mellem 5,26 og 5,40 sekunder i main-serien og mellem 6,55 og 6,73 sekunder i alt-serien. Alt-serien er altså omkring 1,2 til 1,4 sekunder langsommere. Vi har ikke undersøgt årsagen. Den mest nærliggende forklaring er, at standby skal kobles på netværket igen og genetablere replikeringen, mens main-serien blot genstarter containeren, men det er en formodning, ikke noget vi har målt. Tiden afhænger mest af, hvor længe vi selv holdt standby nede (5 sekunder), så tallet siger ikke noget om en "normal" ventetid.

## Ekstra kontrol 1: "WHERE evalueres igen på den nye version af rækken"

Dokumentationen (PostgreSQL 17, afsnit 13.2.1) siger det direkte: "The search condition of the command (the WHERE clause) is re-evaluated to see if the updated version of the row still matches the search condition."

Vi testede det også selv. Vi kørte testen 10 gange med `extra_reeval_runs.py` på PostgreSQL 17.11. Begge sessioner kørte eksplicit Read Committed, og serverens `SHOW transaction_isolation` svarede `read committed` for begge sessioner i alle kørsler. Tabellen blev nulstillet før hvert tilfælde. De rå resultater ligger i `results\extra_reeval_run1.json` til `extra_reeval_run10.json`.

| Tilfælde                           | Forventet                     | Forventet resultat | B blokeret | B ventetid        |
| ---------------------------------- | ----------------------------- | ------------------ | ---------- | ----------------- |
| Lager 2, `stock > 0`               | B 1 række, slutlager 0        | 10 af 10           | 10 af 10   | 1,0 s (min og max) |
| Lager 1, `stock = 1`               | B 0 rækker, slutlager 0       | 10 af 10           | 10 af 10   | 1,0 s (min og max) |

Der var ingen afvigelser. B's ventetid er den tid, scriptet holder A's transaktion åben (`sleep(1.0)`), så den viser kun, at B ventede, til A havde committet.

## Ekstra kontrol 2: "låse og snapshots er lokale for hver server"

Vi fandt ikke en sætning i PostgreSQL-dokumentationen, der generelt siger, at rækkelåse og snapshots er lokale for hver server. Synopsen har derfor ret i, at det ikke står direkte. Tre steder kommer tæt på:

1. Afsnit 26.4.3 (hot standby): "Advisory locks relate only to the server on which they are acquired." Det gælder kun advisory locks, ikke rækkelåse.
2. Afsnit 26.4.1 (hot standby): ændringer er først synlige for nye snapshots på standby, når transaktionens commit er afspillet der. Så standby tager sine egne snapshots.
3. Afsnit 26.3 (failover): hvis den gamle primær starter igen efter en promovering, skal den have besked om, at den ikke længere er primær (STONITH), "to avoid situations where both systems think they are the primary, which will lead to confusion and ultimately data loss". Det beskriver faren ved split brain, men ikke at låse og snapshots er lokale.

Kilder: https://www.postgresql.org/docs/17/hot-standby.html og https://www.postgresql.org/docs/17/warm-standby-failover.html

Vi har kun kigget i PostgreSQL-dokumentationen, ikke i andre kilder.
