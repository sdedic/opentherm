# OpenTherm: protokol a zpracování collectorem

Dokumentace ověřená 26. 11. 2026 má dvě oddělené části:

- [Protokol OpenTherm](#protokol-opentherm): význam zpráv, datových položek
  a bitů podle specifikace, včetně popisu logování brány a rozšíření Geminox.
- [Zpracování collectorem](#zpracování-collectorem): pravidla importu,
  minutové souhrny, databáze a pozorování z konkrétních vstupních logů.

Definice protokolu se nemění při úpravách algoritmu collectoru. Způsob
průměrování, přenosu posledních hodnot ani SQL schéma nejsou pravidla OpenTherm.

## Protokol OpenTherm

Tato část je referencí nezávislou na implementaci collectoru. Markery logu jsou
konvencí OpenTherm Gateway, nikoliv součástí samotného protokolu; rozšíření
výrobce jsou označena zvlášť.

### Markery zpráv v logu brány

Marker je písmeno před osmimístným hexadecimálním rámcem, například `B`
v `B40190300`. Označuje původ a směr zprávy z pohledu OpenTherm brány;
není součástí samotného 32bitového rámce ani stavovým bitem.

| Marker | Odkud → kam | Význam |
| --- | --- | --- |
| `T` | Regulátor → brána | Původní požadavek přijatý od termostatu/regulátoru. |
| `B` | Kotel → brána | Původní odpověď přijatá od kotle. |
| `R` | Brána → kotel | Požadavek upravený nebo samostatně vytvořený bránou. |
| `A` | Brána → regulátor | Odpověď upravená nebo samostatně vytvořená bránou. |

Při nezměněném předání požadavku a odpovědi obvykle vidíme dvojici `T`, `B`.
Markery `R` a `A` umožňují rozlišit zásah brány od původní komunikace zařízení.
`A` znamená **Answer**, tedy odpověď poslanou regulátoru po zásahu brány.
Neoznačuje všechny odpovědi směřující k regulátoru: pokud brána pouze předá
původní odpověď kotle beze změny, v logu je `B` a další záznam `A` nevzniká.
Samotný marker neříká, zda zpráva obsahuje měření, potvrzení zápisu nebo chybu;
to určuje typ zprávy a Data ID uvnitř rámce.
Zdroj: [dokumentace OpenTherm Gateway, Normal operation / Reports](https://otgw.tclcode.com/firmware.html#operation).

### Rozsah specifikace a zdroje

Význam standardních Data ID vychází z uživatelem dodané specifikace
`/tmp/OT-Protocol-Specification-v2-2.pdf`, zejména částí 5.3 a 5.4.
Zkratka CH znamená vytápění, DHW přípravu teplé užitkové vody (TUV).
CH2 je druhý topný okruh. Požadovaná teplota (setpoint) není naměřená teplota.

Veřejné podklady ke konkrétním sestavám Geminox:

- [Siemens QAA73.110, Basic Documentation CE1P2284en, 7. 5. 2001](https://files.remeha.be/documents/archive/CHAPPEE/Controls/QAA%2073/010507%20Siemens%20Albatros%20QAA73.110%20EN.pdf):
  primární dokumentace regulátoru s rozhraním OpenTherm pro jeden nebo dva
  topné okruhy a přípravu TUV. Nabídka funkcí regulátoru nezaručuje přítomnost
  všech čidel v připojeném kotli.
- [Geminox QAA73.110, technický návod](https://www.manualslib.com/manual/2066000/Geminox-Qaa-73-110.html):
  kopie návodu výrobce, včetně nastavení regulace a parametrů LMU.
- [Reproduktor / esphome-OpenthermGW](https://github.com/Reproduktor/esphome-OpenthermGW):
  zkušenost autora se sestavou **Geminox THRi-DC + QAA73**, včetně příkladu
  proprietárního ID 129. Jde o praktické zjištění autora projektu, nikoliv
  zveřejněnou specifikaci výrobce kotle.
- [OpenTherm Gateway: Background information](https://otgw.tclcode.com/background.html):
  dokumentace autora brány k rámcům, typům odpovědí a relativní modulaci.

Podpora položek závisí na konkrétním modelu a firmwaru. Standardní definice
Data ID sama nezaručuje implementaci ve všech kotlech Geminox.

### Typy zpráv a datové formáty

| Typ | Název | Význam |
| --- | --- | --- |
| 0 | ReadData | Požadavek na čtení položky. |
| 1 | WriteData | Požadavek na zápis hodnoty. |
| 2 | InvalidData | Regulátor oznamuje neplatnou/nedostupnou hodnotu. |
| 3 | Reserved | Rezervovaný typ; nepoužívat jako měření. |
| 4 | ReadAck | Odpověď s přečtenou hodnotou. |
| 5 | WriteAck | Potvrzení zápisu. |
| 6 | DataInvalid | Položka je známa, ale data nejsou platná/dostupná. |
| 7 | UnknownDataId | Položka není rozpoznána nebo podporována. |

Nuly v odpovědi `DataInvalid` nejsou naměřená nula. Odpověď `A7` je navíc
odpověď brány, takže sama nedokazuje odmítnutí položky kotlem.


#### Datové formáty

- `f8.8`: 16bitové číslo se znaménkem, dělené 256. Například `0x1580`
  představuje 21,5; záporné hodnoty jsou ve dvojkovém doplňku.
- `s16` / `u16`: celé 16bitové číslo se znaménkem / bez znaménka.
- `HB/LB`: horní/spodní bajt. Každý může nést jinou položku; společné dělení
  256 by pak nemělo význam.
- `flag8`: osm samostatných příznaků, nikoliv jedna fyzikální veličina.

### Data ID 0: stav a řídicí příznaky

Datové slovo ID 0 má 16 bitů: spodní bajt popisuje kotel a horní bajt
příznaky řídicí jednotky. Jedna zpráva popisuje stav, nikoliv minutový souhrn.
Význam bitů vychází z OpenTherm Protocol Specification v2.2, části 5.3.1,
Control and Status Information, strany 24. Rezervované bity jsou popsány
podle této verze; novější verze nebo výrobci je mohou používat jinak.
Počítání bitů začíná nulou: například bit 3 má masku `1 << 3`, tedy 8.

#### Spodní bajt: stav kotle (slave)

Bity 0–7 celého slova popisují stav hlášený kotlem.

| Bit celého slova | Hexadecimální maska | Desítková maska | Význam při nastavení |
| ---: | --- | ---: | --- |
| 0 | `0x0001` | 1 | Porucha — Fault indication |
| 1 | `0x0002` | 2 | Aktivní vytápění — CH mode |
| 2 | `0x0004` | 4 | Aktivní ohřev užitkové vody — DHW mode |
| 3 | `0x0008` | 8 | Plamen zapálen — Flame status |
| 4 | `0x0010` | 16 | Aktivní chlazení — Cooling status |
| 5 | `0x0020` | 32 | Aktivní druhý topný okruh — CH2 mode |
| 6 | `0x0040` | 64 | Diagnostická událost — Diagnostic indication |
| 7 | `0x0080` | 128 | Rezervováno ve specifikaci v2.2 |

CH = central heating (vytápění), DHW = domestic hot water (užitková teplá voda).
Příznak poruchy sám neobsahuje konkrétní kód poruchy. Jednotlivé příznaky
aktivity a plamene jsou samostatné informace.

#### Horní bajt: příznaky řídicí jednotky (master)

Bity 8–15 celého slova odpovídají bitům 0–7 horního bajtu. Kotel je vrací
v odpovědi společně se svým stavem.

| Bit celého slova | Bit horního bajtu | Hexadecimální maska | Desítková maska | Význam při nastavení |
| ---: | ---: | --- | ---: | --- |
| 8 | 0 | `0x0100` | 256 | Vytápění povoleno — CH enable |
| 9 | 1 | `0x0200` | 512 | Ohřev užitkové vody povolen — DHW enable |
| 10 | 2 | `0x0400` | 1024 | Chlazení povoleno — Cooling enable |
| 11 | 3 | `0x0800` | 2048 | Aktivní ekvitermní regulace — OTC active |
| 12 | 4 | `0x1000` | 4096 | Druhý topný okruh povolen — CH2 enable |
| 13 | 5 | `0x2000` | 8192 | Rezervováno ve specifikaci v2.2 |
| 14 | 6 | `0x4000` | 16384 | Rezervováno ve specifikaci v2.2 |
| 15 | 7 | `0x8000` | 32768 | Rezervováno ve specifikaci v2.2 |

**Povolení není skutečný provoz.** Například `CH enable` může být nastavené,
zatímco `CH mode` i `Flame status` jsou nulové. OTC označuje regulaci podle
venkovní teploty (outside temperature compensation).

### Standardní datové položky

Význam a formát položky jsou definicí protokolu. Podpora na konkrétním zařízení,
četnost přenosu a uložení v databázi jsou popsány až v části o zpracování.

| ID | Význam a formát |
| --- | --- |
| 0 | Stav regulátoru a kotle, `flag8/flag8` |
| 1 | Požadovaná výstupní teplota topné vody, `f8.8`, °C |
| 2 | Konfigurace regulátoru / identifikátor člena, `flag8/u8` |
| 3 | Konfigurace kotle / identifikátor člena, `flag8/u8` |
| 5 | Příznaky závady / OEM kód závady, `flag8/u8` |
| 6 | Příznaky vzdáleného přenosu a zápisu parametrů, `flag8/flag8` |
| 8 | Požadovaná teplota topné vody CH2, `f8.8`, °C |
| 14 | Horní omezení relativní modulace, `f8.8`, % |
| 16 | Požadovaná pokojová teplota, `f8.8`, °C |
| 17 | Skutečná relativní modulace, `f8.8`, % |
| 18 | Tlak vody topného okruhu, `f8.8`, bar |
| 19 | Průtok TUV, `f8.8`, l/min |
| 20 | Den v týdnu a čas, speciální HB + minuty v LB |
| 21 | Datum, HB měsíc / LB den |
| 22 | Rok, `u16` |
| 23 | Požadovaná pokojová teplota CH2, `f8.8`, °C |
| 24 | Naměřená pokojová teplota z regulátoru, `f8.8`, °C |
| 25 | Výstupní teplota topné vody z kotle, `f8.8`, °C |
| 26 | Teplota TUV, `f8.8`, °C |
| 27 | Venkovní teplota, `f8.8`, °C |
| 28 | Teplota vratné topné vody, `f8.8`, °C |
| 29 | Teplota solárního zásobníku, `f8.8`, °C |
| 30 | Teplota solárního kolektoru, °C |
| 31 | Výstupní teplota topné vody CH2, `f8.8`, °C |
| 32 | Druhá teplota TUV, `f8.8`, °C |
| 33 | Teplota spalin, `s16`, celé °C |
| 48 | Meze nastavení TUV, HB horní / LB dolní, `s8/s8`, °C |
| 56 | Požadovaná teplota TUV, `f8.8`, °C |
| 57 | Maximální nastavitelná teplota topné vody, `f8.8`, °C |
| 126 | Verze / typ výrobku regulátoru, `u8/u8` |
| 127 | Verze / typ výrobku kotle, `u8/u8` |

#### Další standardní položky

| ID | Význam | Formát / jednotka |
| --- | --- | --- |
| 4 | Vzdálený příkaz | `u8/u8`, příkaz a související data |
| 7 | Řízení chlazení | `f8.8`, % |
| 9 | Vzdálené přepsání požadované pokojové teploty | `f8.8`, °C |
| 10, 11 | Počet a index/hodnota transparentních parametrů (TSP) | `u8/u8`, význam parametrů určuje výrobce |
| 12, 13 | Velikost a index/záznam historie závad (FHB) | `u8/u8` |
| 15 | Maximální výkon kotle / minimální absolutní modulace | HB `u8` kW / LB `u8` % |
| 49 | Horní/dolní mez nastavení maximální teploty topné vody | `s8/s8`, °C |
| 100 | Funkce vzdáleného přepsání | Příznaky |
| 115 | Diagnostický kód výrobce | `u16`, vyžaduje mapu kódů konkrétního výrobce |
| 116–119 | Počty startů hořáku, čerpadla CH, čerpadla/ventilu TUV, hořáku pro TUV | `u16`, v tomto pořadí |
| 120–123 | Provozní hodiny hořáku, čerpadla CH, čerpadla/ventilu TUV, hořáku pro TUV | `u16`, hodiny, v tomto pořadí |
| 124, 125 | Verze protokolu regulátoru / kotle | `f8.8` |

#### Nejednoznačnosti specifikace a OEM kódy

U ID 30 má dodaná specifikace v2.2 rozpor: podrobná část 5.3.4 uvádí
`s16`, souhrnná tabulka 5.4 uvádí `f8.8`. Formát proto vyžaduje ověření
pro konkrétní zařízení.

ID 50 a 58 se v souhrnu dodané v2.2 objevují jako meze a nastavení ekvitermní
křivky, zatímco podrobné tabulky je označují rezervované. Bez dalšího ověření
je proto nelze považovat za jednoznačně definované položky této verze.

ID 5 kombinuje obecné příznaky s kódem výrobce. OEM kód nelze bez dokumentace
konkrétního kotle automaticky zaměnit za číslo chyby zobrazené na displeji.
Podobně bajty ID 2/3 a 126/127 nejsou samy o sobě spolehlivým určením modelu.

### Význam relativní modulace

Podle části 5.3.4 dodané specifikace ID 17 vyjadřuje modulaci **mezi
minimální a maximální úrovní**: 0 % znamená minimální modulaci, 100 % maximální.
Nulovou hodnotu proto nelze samostatně použít jako důkaz vypnutého hořáku;
k tomu slouží příznak plamene v ID 0.

### Rozšíření Geminox / OEM

ID 128–255 nemají ve specifikaci v2.2 univerzální význam pro všechny výrobce.
Pro ID 128 a 130 zde není doložena mapa jednotlivých bitů ani bajtů. Pro ID 129
je k dispozici pouze následující částečné zjištění pro Geminox THRi.

Projekt [esphome-OpenthermGW](https://github.com/Reproduktor/esphome-OpenthermGW#overriding-binary-sensors)
uvádí pro Geminox THRi řízení **cirkulačního čerpadla TUV** v požadavku
ID 129, `bitindex: 4`. Autor čísluje od jedné, tedy v našem číslování jde
o **bit 3, maska `0x0008`**. Jde o zjištění autora projektu pro konkrétní sestavu, nikoliv univerzální
specifikaci výrobce pro všechny modely a firmware Geminox.
Ostatní bity z tohoto příkladu odvodit nelze. Cirkulace TUV navíc není totéž
co ohřev zásobníku ani oběhové čerpadlo vytápění.

### Čísla v menu QAA73 nejsou Data ID

V [návodu Siemens QAA73.110](https://files.remeha.be/documents/archive/CHAPPEE/Controls/QAA%2073/010507%20Siemens%20Albatros%20QAA73.110%20EN.pdf)
jsou servisní položky číslovány jako řádky menu. Například řádek **57**
zobrazuje teplotu vratné vody a řádek **58** teplotu spalin. Na sběrnici
odpovídají těmto veličinám Data ID **28** a **33**, nikoliv 57 a 58.
Stejně tak nelze čísla parametrů LMU převzít přímo jako OpenTherm Data ID.

## Zpracování collectorem

Tato část popisuje současné rozhodnutí aplikace: které zprávy přijímá, jak je
shrnuje do minut a jak pokračuje po restartu. Při změně implementace se mění
zdejší pravidla; referenční význam OpenTherm zpráv výše zůstává stejný.
Podrobnosti SQL schématu jsou také v [DATABASE.md](DATABASE.md).

### Jak číst minutovou hodnotu

Sloupec `minute_records.status` obsahuje bitové OR celých 16bitových hodnot
OpenTherm **Data ID 0 (Status)** platných během příslušné UTC minuty:
přijatých odpovědí i posledního známého stavu přeneseného do začátku minuty.
Je dostupný také ve view `boiler_states`.

#### Stavové bity: bitové OR

Zdrojem nového stavu jsou pouze platné odpovědi kotle: marker `B`, typ `READ_ACK` (4),
Data ID 0. Požadavky termostatu, marker `A` a rámce s chybou validace se nezahrnují.

* Nastavený bit znamená, že byl nastavený v některém přijatém nebo přeneseném stavu minuty.
* Nenastavený bit znamená, že nebyl nastavený v žádném známém stavu minuty.
  Nezaručuje, že stav během nepozorované části minuty nenastal nebo že jej
  zařízení podporuje a správně hlásí.
* `NULL` znamená, že status dosud není známý ani z databáze, ani ze vstupu.
* `0` je známý status se všemi bity nulovými, nikoli chybějící údaj; může být přenesený.

Například OR odpovědí `0x030A` a `0x030C` je `0x030E`. V takové minutě byly
zaznamenány aktivní vytápění, aktivní ohřev užitkové vody a plamen. Neznamená to,
že byly všechny tyto stavy aktivní současně nebo po celou minutu.

OR se slučuje také mezi soubory rozdělujícími stejnou minutu. Nevztahuje se na něj
pravidlo „první soubor vyhrává“, které platí pro průměry číselných senzorů.
Do sloupce vstupuje i poslední známý stav z předchozí minuty, platný do další
stavové odpovědi. Pokud nová odpověď přijde přesně na hranici minuty, starý stav
se do nové minuty nezahrne: je nahrazen okamžitě.

#### Spojité veličiny: minutové průměry

Teploty, tlak vody a modulace se **neslučují pomocí OR**. Ze skutečných
platných měření dané veličiny v minutě se ukládá aritmetický průměr. Například
20 °C a 24 °C dají 22 °C. Jde o průměr vzorků, nikoliv časově vážený průměr;
přenesená hodnota se k novým měřením nepřidává jako další vzorek.

Pokud v minutě nepřijde žádné nové měření veličiny, použije se její poslední
známá jednotlivá hodnota. Neznámá veličina zůstane `NULL`; nula je platná hodnota.
Pokud první soubor obsahuje jen přenesenou hodnotu a další soubor téže minuty
přinese skutečná měření, nahradí ji jejich průměr. První skutečně změřený
průměr pro danou veličinu a minutu pak zůstává zachován i při čtení dalších
souborů; trvalé součty a počty vzorků se neukládají.

#### Přenos mezi minutami, soubory a streamy

**Nenastavený bit neznamená chybějící informaci.** Pokud není celé `status`
`NULL`, nulový konkrétní bit znamená, že nebyl aktivní v žádném známém stavu
minuty. `NULL` znamená, že dosud nebyl zjištěn žádný výchozí status.
Z `status` samotného nelze rozlišit nové měření od přenesené informace.

Poslední přijatý status a hodnoty senzorů platí **až do dalšího platného údaje**,
bez výchozího časového omezení. Přenos funguje mezi minutami, soubory i po
restartu. Když v minutě nepřijde nová teplota, použije se poslední jednotlivé
měření, nikoliv předchozí minutový průměr. Přijdou-li nová měření, ukládá se
jejich průměr podle pravidel souborových hranic v `DATABASE.md`.
Chybějící minuty do následující pozorované minuty se doplní přenesenými hodnotami;
za poslední pozorovaný čas se historie nedoplňuje.

Při prvním zpracování po startu se načte checkpoint daného streamu z databáze.
Ten uchovává skutečné poslední hodnoty a celý poslední status. Pokud neexistuje,
importér **přímo v databázi přes všechny streamy** vyhledá pro každou položku
nejnovější minutový záznam před první zpracovávanou minutou, který nemá tuto
položku `NULL`. Nový stream tak naváže i na historii předchozího streamu.
Pokud poslední minuta některou položku neobsahuje, hledá se pro tuto položku
dále do minulosti. Při shodném čase má přednost vlastní stream, pak rozhoduje
identifikátor streamu. Při aktualizaci se zachová i již uložená část téže minuty
vlastního streamu. Nula je platná hodnota. Minutové průměry a OR slouží jen jako
přibližný výchozí stav; přesné poslední měření z nich obnovit nelze.
Záznamy z budoucích minut se nepoužijí. Existující přesný checkpoint vlastního
streamu má před tímto náhradním dohledáním přednost.

#### Počty změn stavových bitů

| Sloupec | Význam |
| --- | --- |
| `ch_changes` | Počet změn aktivity vytápění (bit 1). |
| `dhw_changes` | Počet změn aktivity ohřevu TUV (bit 2). |
| `flame_changes` | Počet změn stavu plamene/hořáku (bit 3). |
| `burner_starts` | Pouze počet změn plamene z vypnuto na zapnuto. |

Započítají se obě hrany, zapnutí i vypnutí. Opakovaný stejný status ani první
zjištění neznámého stavu není změna. Změna přesně na hranici minut patří nové
minutě. Čítače jsou `NULL`, dokud není stav známý, poté nula nebo počet změn.
Časové souhrny `*_seconds` integrují trvání posledního známého stavu.
Volitelný `--max-status-gap` zachovává možnost omezit pouze odhad dob provozu
a přechodů; standardně není nastaven a přenášené hodnoty neexpirují.

### Mapování přenášených položek do SQL

Tabulka uvádí sloupce `minute_records`; ostatní Data ID nemají vlastní uložený
sloupec a zůstávají v záložních logách. Číselné veličiny se ukládají jako
minutové průměry, případně přenesené poslední hodnoty podle pravidel výše.

| Data ID | Uložení |
| --- | --- |
| 0 | `status` jako minutové OR; také odvozené doby provozu a starty |
| 17 | `modulation` |
| 18 | `water_pressure` |
| 24 | `room_temperature` |
| 25 | `flow_temperature` |
| 26 | `dhw_temperature` |
| 27 | `outside_temperature` |
| 28 | `return_temperature` |
| 33 | `exhaust_temperature` |

Collector pasivně zpracovává zachycené zprávy; další Data ID aktivně nečte.
Chybné rámce a záporné odpovědi nejsou číselným měřením. ID 30, 31 a 32
v analyzovaném archivu neposkytují platná měření a nemají SQL sloupce.
Proprietární ID 128–130 se v SQL také neukládají.

### Časové souhrny, checkpoint a aktualizace databáze

`status` popisuje výskyt bitů v přijatých i přenesených stavech. Pro délku provozu slouží
`ch_active_seconds`, `dhw_active_seconds`, `flame_on_seconds` a
`status_known_seconds`. Počet pozorovaných zapálení je `burner_starts`.
Z OR statusu samotného délku provozu ani počet přepnutí určit nelze.

`capture_streams.status_bits` je pouze poslední spodní bajt
potřebný pro pokračování výpočtu po restartu. Není to minutové OR ani historie.

Při aktualizaci existující databáze se nový sloupec přidá automaticky.
Starší řádky mají `NULL`; původní stavové odpovědi v SQL nejsou, takže jejich
OR lze doplnit pouze novým zpracováním záložních logů. Checkpointy se samy nemažou.
Nová pravidla přenosu a počty změn se použijí při dalším importu; staré minuty
se automaticky nepřepočítávají. `capture_streams.last_values` navíc uchovává
poslední jednotlivé hodnoty a celý status pro přesné pokračování.

Počet `burner_starts` vzniká z přechodů statusu; není to odečet celoživotního
čítače ID 116.

### Odhad výkonu v databázi

Současný generovaný SQL sloupec `boiler_output_kw` používá dohodnutý
zjednodušený výpočet `0.5 + modulation * 16.5 / 100`. Tedy 0 % odpovídá
0,5 kW, 50 % odpovídá 8,75 kW a 100 % odpovídá 17 kW. Jde o odhad podle zvoleného
modelu, nikoliv měřený okamžitý tepelný výkon a nikoliv přesný fyzikální
převod významu ID 17. Výchozích 0,5 kW je zvolený základ pro orientační
odhad spotřeby, nikoliv naměřený minimální výkon hořáku. Výpočet se nenuluje
podle bitu plamene; neznámá modulace zůstává `NULL`. Při otevření starší
databáze se automaticky přepočítá i výkon historických řádků, bez nového
importu logů a bez změny checkpointů.

Pro jiný model založený na normativním významu relativní modulace by při hoření
připadal v úvahu vztah `Pmin + (Pmax - Pmin) * modulation / 100`, při
vypnutém hořáku nula. Vyžadoval by ověřené meze výkonu a časové přiřazení
stavu plamene k měření; samotný minutový průměr modulace to nezajišťuje.
Ani takový model nenahrazuje měření dodaného tepla.

### SQL příklady

Výrazy fungují v PostgreSQL i SQLite. Pro vstupní `NULL` zůstávají výsledky
testů bitů také `NULL`.

```sql
SELECT
    minute_utc,
    status,
    (status & 1) <> 0 AS fault_seen,
    (status & 2) <> 0 AS heating_seen,
    (status & 4) <> 0 AS dhw_seen,
    (status & 8) <> 0 AS flame_seen,
    (status & 256) <> 0 AS heating_enabled_seen,
    (status & 512) <> 0 AS dhw_enabled_seen,
    (status & 2048) <> 0 AS otc_seen
FROM minute_records
WHERE stream_id = 'default'
ORDER BY minute_utc;
```

Rozdělení na dva bajty:

```sql
SELECT
    minute_utc,
    status & 255 AS boiler_status,
    (status >> 8) & 255 AS controller_status
FROM minute_records;
```

### Hodinové a denní statistiky

View `hourly_stats` a `daily_stats` přímo z minutových záznamů pro každý stream
počítají průměr venkovní teploty a statistiky výkonu a energie za UTC hodinu/den.
`heating_pwr` je průměrný výkon v kW pouze z minut s aktivním vytápěním CH
bez ohřevu TUV. `boiler_consumption` sčítá odhadovanou energii pouze minut
s aktivním CH nebo TUV; `heating_consumption` pouze minut s aktivním CH bez TUV.
Pro jednu zahrnutou minutu je energie `boiler_output_kw / 60` v kWh.

Minuty bez aktivního CH i TUV se do žádného průměru výkonu ani spotřeby
nezapočítávají, ani když je jejich uložený odhad výkonu nenulový. Aktivitu
určuje příslušný bit statusu nebo kladná doba `ch_active_seconds` /
`dhw_active_seconds`; samotné povolení režimu ani plamen nestačí.
Pokud TUV běžela alespoň část minuty, celá minuta je z topných statistik
vyřazena, protože minutový průměr výkonu nelze rozdělit mezi oba režimy.
Neznámý stav se nepovažuje za zapnutý ani vypnutý. Bez aktivního vytápění
je `heating_pwr` `NULL`; při známé neaktivitě je spotřeba nula.
Denní průměry vycházejí přímo z minut, nikoliv z neváženého průměru hodin.

View obsahují i počty známých minut teploty (`minute_count`), výkonu
při CH/TUV (`power_minute_count`) a při CH bez TUV (`heating_minute_count`).
Započítávají se přenesené hodnoty; chybějící záznamy se nenahrazují nulami.
Každý zahrnutý minutový záznam představuje pro součet jednu minutu, i je-li poslední minuta
záchytu neúplná. Jde o orientační energii podle zvoleného modelu, nikoliv
měřenou spotřebu plynu. Podrobnosti a příklady jsou v
[DATABASE.md](DATABASE.md#hourly-and-daily-statistics).

### Pozorování z konkrétního archivu

Následující údaje jsou výsledkem analýzy 233 souborů v
`/space/svata/kotel/data/202104-202106`, nikoliv zárukou protokolu ani všech
kotlů Geminox. V platných rámcích se objevuje **34 různých Data ID**, včetně
dotazů bez dostupné hodnoty. Výskyt dotazu sám o sobě nedokazuje podporu položky.
Přesný model a firmware kotle ani regulátoru zde nebyly ověřeny.

#### Standardní položky pozorované v logách

| ID | Pozorování v archivu |
| --- | --- |
| 0 | `B ReadAck`; 170 692 odpovědí |
| 1 | `WriteAck` |
| 2 | Potvrzený zápis `0x0004` |
| 3 | Čtení `0x0904` |
| 5 | Jedna odpověď `0x0000` |
| 6 | Čtení `0x0707` |
| 8 | `T InvalidData`, `B DataInvalid` |
| 14 | Potvrzený zápis 100 % |
| 16 | Potvrzený zápis 21 °C |
| 17 | 42 673 odpovědí `ReadAck` |
| 18 | 4 267 odpovědí `ReadAck` |
| 19 | Dotazy `T`, odpovědi `A UnknownDataId`; bez hodnoty `B` |
| 20 | Potvrzené zápisy |
| 21 | Potvrzené zápisy |
| 22 | Potvrzený zápis 2021 |
| 23 | Potvrzený zápis 0 °C; samotná hodnota nedokazuje aktivní druhý okruh |
| 24 | 42 672 odpovědí `WriteAck` |
| 25 | 42 673 odpovědí `ReadAck` |
| 26 | 42 673 odpovědí `ReadAck` |
| 27 | 42 672 odpovědí `ReadAck` |
| 28 | 128 021 odpovědí; také 85 348 dodatečných dotazů `R` |
| 29 | Dotazy `T`, odpovědi `A UnknownDataId`; bez hodnoty `B` |
| 30 | `B DataInvalid`, bez měření; viz poznámka níže |
| 31 | `B DataInvalid`, bez měření |
| 32 | `B DataInvalid`, bez měření |
| 33 | 42 675 odpovědí `ReadAck` |
| 48 | `0x410A`, tedy 65 / 10 °C |
| 56 | Potvrzené zápisy, nejčastěji 30 a 55 °C |
| 57 | Čtení 80 °C; nejde o aktuální teplotu vody |
| 126 | Potvrzený zápis `0x0101` |
| 127 | Čtení `0x6401`; nejde o verzi OpenTherm |

U ID 30 archiv nenese platnou hodnotu, takže z něj nelze rozhodnout rozpor
ve specifikaci ohledně datového formátu. U ID 19 a 29 pochází záporná odpověď
od brány (`A`), nikoliv od kotle (`B`); samotný archiv proto neprokazuje,
že by kotel tyto položky nepodporoval.

#### Proprietární položky pozorované v logách

| ID | Pozorování | Co lze doložit |
| --- | --- | --- |
| 128 | 42 667 odpovědí `B DataInvalid`, 5× `B UnknownDataId` | Použitelné měření ani význam dat nejsou doloženy. |
| 129 | 42 670 potvrzených zápisů, 5× `B UnknownDataId`; nejčastěji `0x0201`, `0x020A` | Význam celého slova není ověřen. Existuje níže uvedený příklad jednoho bitu pro THRi. |
| 130 | 42 666 potvrzených zápisů, 5× `B UnknownDataId`; nejčastěji `0x9053`, `0x9051` | Význam jednotlivých bitů/bajtů není ověřen. |
