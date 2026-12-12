-- =====================================================================
-- Entity matching TF-IDF (n-gramy znakowe) - wersja natywna Snowflake
-- Na podstawie: https://medium.com/snowflake/entity-matching-using-tf-idf-in-snowpark-python-3d1942d4ef19
-- Zamiast sklearn TfidfVectorizer + NearestNeighbors używamy:
--   * SQL do pocięcia tekstu na 3-gramy znakowe,
--   * SQL do policzenia wag TF-IDF,
--   * "hashing trick" -> wektor o stałym wymiarze typu VECTOR(FLOAT, 1024),
--   * VECTOR_COSINE_SIMILARITY do wyszukania najbliższego sąsiada.
-- Łączymy BAZA_KLIENTOW z BAZA_KLIENTOW_WWW po: imię, nazwisko, miasto, ulica.
-- PESEL NIE jest używany do łączenia - służy tylko do oceny trafności.
-- =====================================================================
--
-- JAK TO DZIAŁA
--
-- Uwaga: NIE wybieramy X najpopularniejszych 3-gramów. Bierzemy WSZYSTKIE,
-- każdy dostaje wagę (częste -> niska, rzadkie -> wysoka), a potem hashujemy
-- je do 1024 "szufladek".
--
-- 1. Tekst rekordu
--    Każdy rekord to jeden napis, np. ' serwacy czurlow warszawa postepu '.
--    Spacje na brzegach sprawiają, że początki/końce słów też tworzą 3-gramy.
--
-- 2. Lista 3-gramów
--    Okno długości 3 przesuwane o jeden znak:
--    ' se', 'ser', 'erw', 'rwa', 'wac', 'acy', 'cy ', ...
--    Literówki nie przeszkadzają: 'warszawa' i 'waszawa' różnią się tylko
--    kilkoma 3-gramami, większość jest wspólna.
--
-- 3. TF-IDF (ważony "count")
--    TF  = udział danego 3-gramu wśród 3-gramów rekordu (count / liczba 3-gramów),
--    IDF = ln((N+1)/(df+1)) + 1, gdzie df = w ilu rekordach występuje 3-gram.
--    waga = TF * IDF
--    - 3-gram częsty (np. 'war' w setkach rekordów z Warszawą) -> niskie IDF,
--      mało mówi o konkretnej osobie;
--    - 3-gram rzadki (np. 'czu' z nazwiska Czurlow) -> wysokie IDF,
--      mocno identyfikuje osobę.
--    Popularność OBNIŻA wagę, a nie decyduje o tym, czy 3-gram wchodzi do wektora.
--
-- 4. Z macierzy do wektora (hashing trick)
--    Teoretycznie byłaby to macierz: wiersze = rekordy, kolumny = wszystkie
--    różne 3-gramy (kilka tysięcy kolumn, prawie same zera). Zamiast numerować
--    3-gramy liczymy mod(abs(hash(ngram)), 1024) - każdy 3-gram trafia
--    deterministycznie do jednej z 1024 pozycji, a jego waga jest tam dodawana.
--    Efekt: każdy rekord to VECTOR(FLOAT, 1024). Na pozycjach jego 3-gramów
--    są wagi, na pozostałych zera. Czasem dwa różne 3-gramy trafią do tej samej
--    pozycji (kolizja) - to tylko lekko zaszumia wynik.
--
--    Jak działa hashowanie: mod(abs(hash(ngram)), 1024)
--    - hash(ngram)  zamienia tekst na dużą liczbę (64 bity); jest deterministyczny:
--                   ten sam napis ZAWSZE daje ten sam wynik, a wyniki wyglądają
--                   losowo, więc 3-gramy rozkładają się równo po pozycjach;
--    - abs(...)     hash może być ujemny, a pozycja nie;
--    - mod(..,1024) reszta z dzielenia -> numer pozycji 0..1023.
--    Przykład: 'war' -> 884 (zawsze), 'ars' -> 833, 'czu' -> 84, 'War' -> 657
--    (wielka litera = inny hash, dlatego w kroku 1 robimy lower()).
--    Nie musimy wiedzieć, co gdzie trafi - ważne, że ta sama reguła działa
--    w obu bazach, więc wspólne 3-gramy lądują na tych samych pozycjach.
--    Sam numer pozycji nic nie znaczy, to tylko "adres" 3-gramu.
--
--    POZYCJA w wektorze zależy tylko od funkcji hash (treści 3-gramu).
--    WARTOŚĆ na pozycji = waga TF-IDF, czyli:
--    - IDF - unikalność 3-gramu w całym zbiorze (rzadki = wysoka waga),
--    - TF  - jak często 3-gram występuje w danym rekordzie
--            (np. 'ska' w 'kowalska wilczyńska' liczy się podwójnie),
--    - przy kolizji wagi 3-gramów z tej samej pozycji się sumują (sum(waga)),
--    - pozycje bez żadnego 3-gramu rekordu = 0.
--    Kolizje można sprawdzić:
--    select mod(abs(hash(ngram)),1024) as pozycja, count(distinct ngram)
--    from em_tfidf group by 1 order by 2 desc;
--    Różnica względem artykułu: tam TfidfVectorizer (sklearn) buduje dokładny
--    słownik (osobna kolumna na każdy 3-gram); u nas hash zastępuje słownik,
--    żeby zmieścić się w natywnym typie VECTOR.
--
-- 5. Dopasowanie
--    Każdy wektor z BAZA_KLIENTOW porównujemy z każdym z BAZA_KLIENTOW_WWW
--    przez podobieństwo cosinusowe (VECTOR_COSINE_SIMILARITY):
--    1 = identyczny "profil" 3-gramów, 0 = brak wspólnych.
--    Liczy się kąt między wektorami, a nie długość, więc długość napisu
--    nie ma dużego znaczenia. Dla każdego klienta zostawiamy jednego
--    najbardziej podobnego (QUALIFY ROW_NUMBER() = 1) - odpowiednik
--    NearestNeighbors(n_neighbors=1) z artykułu.
--
-- 6. Ocena
--    PESEL nie bierze udziału w dopasowaniu - używamy go tylko na końcu,
--    żeby sprawdzić, czy znaleziona para to ta sama osoba.
--
-- Krótko: tekst -> wszystkie 3-gramy -> waga TF-IDF (rzadkie = ważne)
--         -> hash do 1024 pozycji -> wektor -> cosinus -> najbliższy sąsiad.
-- =====================================================================
use schema sgh.public;

set wymiar = 1024;   -- liczba "kubełków" hashowania = wymiar wektora
set n = 3;           -- długość n-gramu

-- 1. Teksty do porównania (normalizacja: małe litery, tylko litery/cyfry/spacje)
create or replace temporary table em_teksty as
select 'K' as zrodlo, pesel,
       ' ' || regexp_replace(lower(trim(imie) || ' ' || trim(nazwisko) || ' ' ||
              trim(miasto_zameldowania) || ' ' || trim(ulica_zamieszkania)), '[^a-z0-9ąćęłńóśźż ]', '') || ' ' as tekst
from sgh.public.baza_klientow
union all
select 'W', pesel,
       ' ' || regexp_replace(lower(trim(imie) || ' ' || trim(nazwisko) || ' ' ||
              trim(miejsce_zamieszkania) || ' ' || trim(ulica_zamieszkania)), '[^a-z0-9ąćęłńóśźż ]', '') || ' '
from sgh.public.baza_klientow_www;

select * from em_teksty;

-- 2. Cięcie na 3-gramy znakowe (odpowiednik funkcji ngrams() z artykułu)
create or replace temporary table em_ngramy as
with pozycje as (
    select row_number() over (order by seq4()) as poz
    from table(generator(rowcount => 200))
)
select t.zrodlo, t.pesel, substr(t.tekst, p.poz, $n) as ngram
from em_teksty t
join pozycje p on p.poz <= length(t.tekst) - $n + 1;

select * from em_ngramy order by zrodlo, pesel;

-- 3. TF-IDF: tf = udział n-gramu w dokumencie, idf = ln(N / df) (+1 jak w sklearn)
create or replace temporary table em_tfidf as
with tf as (
    select zrodlo, pesel, ngram,
           count(*) / sum(count(*)) over (partition by zrodlo, pesel) as tf
    from em_ngramy
    group by zrodlo, pesel, ngram
),
df as (
    select ngram, count(distinct zrodlo || pesel) as df from em_ngramy group by ngram
),
n_dok as (select count(*) as n from em_teksty)
select tf.zrodlo, tf.pesel, tf.ngram,
       tf.tf * (ln((n_dok.n + 1) / (df.df + 1)) + 1) as waga
from tf join df using (ngram) cross join n_dok;

select * from em_tfidf order by zrodlo, pesel, waga desc;

-- 4. Hashing trick: n-gram -> numer kubełka, budowa gęstego wektora VECTOR(FLOAT, 1024)
create or replace temporary table em_wektory as
with kubelki as (
    select zrodlo, pesel, mod(abs(hash(ngram)), $wymiar) as idx, sum(waga) as waga
    from em_tfidf
    group by 1, 2, 3
),
siatka as (   -- każdy dokument x każdy indeks 0..wymiar-1 (zera tam, gdzie brak n-gramu)
    select d.zrodlo, d.pesel, g.idx
    from (select distinct zrodlo, pesel from em_teksty) d
    cross join (select seq4() as idx from table(generator(rowcount => 1024))) g
)
select s.zrodlo, s.pesel,
       array_agg(coalesce(k.waga, 0)::float) within group (order by s.idx)::vector(float, 1024) as wektor
from siatka s
left join kubelki k on k.zrodlo = s.zrodlo and k.pesel = s.pesel and k.idx = s.idx
group by s.zrodlo, s.pesel;

select * from em_wektory;

-- 5. Najbliższy sąsiad (cosine similarity) dla każdego klienta z BAZA_KLIENTOW
create or replace temporary table em_dopasowania as
select k.pesel as pesel_k,
       w.pesel as pesel_www,
       vector_cosine_similarity(k.wektor, w.wektor) as podobienstwo
from em_wektory k
join em_wektory w on k.zrodlo = 'K' and w.zrodlo = 'W'
qualify row_number() over (partition by k.pesel order by podobienstwo desc) = 1;

select * from em_dopasowania order by podobienstwo desc;

-- 6. Wynik z podglądem danych z obu baz
select d.podobienstwo,
       k.imie, k.nazwisko, k.miasto_zameldowania, k.ulica_zamieszkania,
       w.imie as imie_www, w.nazwisko as nazwisko_www,
       w.miejsce_zamieszkania as miasto_www, w.ulica_zamieszkania as ulica_www,
       d.pesel_k = d.pesel_www as czy_trafione
from em_dopasowania d
join sgh.public.baza_klientow k on k.pesel = d.pesel_k
join sgh.public.baza_klientow_www w on w.pesel = d.pesel_www
order by d.podobienstwo;

-- 7. Ocena: trafność (PESEL jako "prawda") w zależności od progu podobieństwa
select prog,
       count_if(podobienstwo >= prog) as dopasowane,
       count_if(podobienstwo >= prog and pesel_k = pesel_www) as poprawne,
       round(poprawne / nullif(dopasowane, 0) * 100, 1) as precyzja_proc
from em_dopasowania
cross join (select column1 as prog from values (0.5), (0.6), (0.7), (0.8), (0.9)) p
group by prog
order by prog;

-- 8. Pary z podobieństwem > 0.8 - całe rekordy jeden pod drugim
--    (najpierw rekord z BAZA_KLIENTOW, pod nim dopasowany z BAZA_KLIENTOW_WWW)
with pary as (
    select row_number() over (order by podobienstwo desc) as nr_pary, pesel_k, pesel_www, podobienstwo
    from em_dopasowania
    where podobienstwo > 0.8
)
select p.nr_pary, 1 as kolejnosc, 'BAZA_KLIENTOW' as zrodlo, p.podobienstwo,
       k.pesel, k.imie, k.nazwisko, k.plec, k.data_urodzenia,
       k.miasto_zameldowania as miasto, k.ulica_zamieszkania as ulica, k.numer_domu,
       null as kod_pocztowy, null as e_mail,
       k.grupa, k.id_taryfy, k.tel_used, k.tel_sold, k.czas_w_miesiacu, k.czas_dzisiaj,
       k.status, k.liczba_punktow, k.pesel_rc, k.pesel_gender, k.osoba
from pary p join sgh.public.baza_klientow k on k.pesel = p.pesel_k
union all
select p.nr_pary, 2, 'BAZA_KLIENTOW_WWW', p.podobienstwo,
       w.pesel, w.imie, w.nazwisko, w.plec, w.data_urodzenia,
       w.miejsce_zamieszkania, w.ulica_zamieszkania, w.numer_domu,
       w.kod_pocztowy, w.e_mail,
       null, null, null, null, null, null,
       null, null, null, null, null
from pary p join sgh.public.baza_klientow_www w on w.pesel = p.pesel_www
order by nr_pary, kolejnosc;
