-- =====================================================================
-- ZADANIE: Filtrowanie danych wyrażeniami regularnymi (Snowflake)
-- Tabela: SGH.PUBLIC.BAZA_KLIENTOW
-- =====================================================================
-- Używamy wbudowanej funkcji:
--     REGEXP_INSTR(kolumna, 'wzorzec') > 0
-- Warunek jest prawdziwy, gdy wzorzec występuje GDZIEKOLWIEK w tekście
-- (tak jak na regexone.com). Jeśli chcesz dopasować cały tekst,
-- użyj ^ na początku i $ na końcu.
--
-- Wpisz swój wzorzec w miejsce  'TU_WPISZ_REGEX'
--
-- UWAGA: w Snowflake backslash w stringu trzeba podwoić:
--     \d  ->  '\\d'      \s  ->  '\\s'      \.  ->  '\\.'
--
-- Ściąga:
--   abc  litery            \d  cyfra          \D  nie-cyfra
--   .    dowolny znak      \.  kropka
--   [abc] tylko a, b lub c [^abc] nie a, b, c [a-z] [0-9] zakresy
--   \w  znak alfanumeryczny  \W  znak niealfanumeryczny
--   {m} m powtórzeń  {m,n} od m do n  * zero lub więcej  + jedno lub więcej
--   ?   znak opcjonalny    \s  biały znak     \S  nie-biały znak
--   ^...$ początek i koniec
-- =====================================================================

USE DATABASE SGH;
USE SCHEMA PUBLIC;


-- ---------------------------------------------------------------------
-- Lekcja 1: Litery
-- Znajdź klientów, których NAZWISKO zawiera ciąg "ski".
-- ---------------------------------------------------------------------
SELECT IMIE, NAZWISKO
FROM BAZA_KLIENTOW
WHERE REGEXP_INSTR(NAZWISKO, 'TU_WPISZ_REGEX') > 0;


-- ---------------------------------------------------------------------
-- Lekcja 2: Cyfry (\d)
-- Znajdź adresy, w których NUMER_DOMU zawiera co najmniej 3 cyfry
-- stojące obok siebie (np. 117, 20/120).
-- ---------------------------------------------------------------------
SELECT ULICA_ZAMIESZKANIA, NUMER_DOMU
FROM BAZA_KLIENTOW
WHERE REGEXP_INSTR(NUMER_DOMU, 'TU_WPISZ_REGEX') > 0;


-- ---------------------------------------------------------------------
-- Lekcja 3: Kropka – dowolny znak (.)
-- MIASTO_ZAMELDOWANIA ma literówki. Znajdź warianty "WAR?ZAWA",
-- gdzie w miejscu ? może stać dowolny znak (WARSZAWA, WARZZAWA...).
-- ---------------------------------------------------------------------
SELECT MIASTO_ZAMELDOWANIA, COUNT(*) AS LICZBA
FROM BAZA_KLIENTOW
WHERE REGEXP_INSTR(MIASTO_ZAMELDOWANIA, 'TU_WPISZ_REGEX') > 0
GROUP BY 1 ORDER BY 2 DESC;


-- ---------------------------------------------------------------------
-- Lekcja 4: Wybrane znaki [abc]
-- Znajdź numery domów zawierające literę A, B lub C (np. 25C/24, 18A).
-- ---------------------------------------------------------------------
SELECT ULICA_ZAMIESZKANIA, NUMER_DOMU
FROM BAZA_KLIENTOW
WHERE REGEXP_INSTR(NUMER_DOMU, 'TU_WPISZ_REGEX') > 0;


-- ---------------------------------------------------------------------
-- Lekcja 5: Wykluczanie znaków [^abc]
-- Znajdź miasta, których nazwa NIE zaczyna się na literę W.
-- (Podpowiedź: ^ na początku wzorca to "początek tekstu",
--  a ^ wewnątrz [] to "nie".)
-- ---------------------------------------------------------------------
SELECT MIASTO_ZAMELDOWANIA, COUNT(*) AS LICZBA
FROM BAZA_KLIENTOW
WHERE REGEXP_INSTR(MIASTO_ZAMELDOWANIA, 'TU_WPISZ_REGEX') > 0
GROUP BY 1 ORDER BY 2 DESC;


-- ---------------------------------------------------------------------
-- Lekcja 6: Zakresy [a-z] [0-9]
-- Znajdź numery domów, w których po cyfrze stoi litera z zakresu D–Z
-- (np. 16F/21).
-- ---------------------------------------------------------------------
SELECT ULICA_ZAMIESZKANIA, NUMER_DOMU
FROM BAZA_KLIENTOW
WHERE REGEXP_INSTR(NUMER_DOMU, 'TU_WPISZ_REGEX') > 0;


-- ---------------------------------------------------------------------
-- Lekcja 7: Powtórzenia {m} {m,n}
-- Znajdź klientów, których TEL_USED jest liczbą DOKŁADNIE dwucyfrową.
-- Użyj \d i {m} oraz ^...$.
-- ---------------------------------------------------------------------
SELECT IMIE, NAZWISKO, TEL_USED
FROM BAZA_KLIENTOW
WHERE REGEXP_INSTR(TEL_USED::STRING, 'TU_WPISZ_REGEX') > 0;


-- ---------------------------------------------------------------------
-- Lekcja 8: Gwiazdka i plus (* +)
-- Znajdź numery w formacie "liczba/liczba" (np. 12/16, 4/23),
-- bez żadnych liter. Cały tekst musi pasować (^...$).
-- ---------------------------------------------------------------------
SELECT ULICA_ZAMIESZKANIA, NUMER_DOMU
FROM BAZA_KLIENTOW
WHERE REGEXP_INSTR(NUMER_DOMU, 'TU_WPISZ_REGEX') > 0;


-- ---------------------------------------------------------------------
-- Lekcja 9: Znak opcjonalny (?)
-- W polu IMIE są literówki. Znajdź imiona MICHAL oraz MIHAL/MICAL...
-- Konkretnie: dopasuj "MICHAL" i "MIHAL" jednym wzorcem
-- (litera C jest opcjonalna).
-- ---------------------------------------------------------------------
SELECT IMIE, COUNT(*) AS LICZBA
FROM BAZA_KLIENTOW
WHERE REGEXP_INSTR(IMIE, 'TU_WPISZ_REGEX') > 0
GROUP BY 1 ORDER BY 2 DESC;


-- ---------------------------------------------------------------------
-- Lekcja 10: Białe znaki (\s)
-- Znajdź ulice, które zaczynają się od spacji (błąd w danych,
-- np. " FOKSAL").
-- ---------------------------------------------------------------------
SELECT '[' || ULICA_ZAMIESZKANIA || ']' AS ULICA
FROM BAZA_KLIENTOW
WHERE REGEXP_INSTR(ULICA_ZAMIESZKANIA, 'TU_WPISZ_REGEX') > 0;


-- ---------------------------------------------------------------------
-- Zadanie dodatkowe: Początek i koniec (^...$)
-- Znajdź PESEL-e osób urodzonych w 2000+ zapisane poprawnie:
-- dokładnie 11 cyfr, zaczynające się od "00".
-- ---------------------------------------------------------------------
SELECT PESEL, IMIE, NAZWISKO
FROM BAZA_KLIENTOW
WHERE REGEXP_INSTR(PESEL, 'TU_WPISZ_REGEX') > 0;
