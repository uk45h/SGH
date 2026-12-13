-- Ladowanie s3://sgh-dane/baza_klientow_mc.csv -> SGH.PUBLIC.BAZA_KLIENTOW_MC
-- Uwaga: nazwa pliku w S3 jest malymi literami (S3 rozroznia wielkosc liter).

USE DATABASE SGH;
USE SCHEMA PUBLIC;

-- Format pliku: separator ';', naglowek w pierwszej linii, data DD.MM.YYYY HH24:MI:SS
CREATE OR REPLACE FILE FORMAT SGH.PUBLIC.CSV_BAZA_KLIENTOW_FMT
  TYPE = CSV
  FIELD_DELIMITER = ';'
  SKIP_HEADER = 1
  FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  TRIM_SPACE = TRUE
  EMPTY_FIELD_AS_NULL = TRUE
  TIMESTAMP_FORMAT = 'DD.MM.YYYY HH24:MI:SS'
  ENCODING = 'UTF8';

-- Tabela docelowa (PESEL jako VARCHAR, zeby zachowac zera wiodace)
CREATE OR REPLACE TABLE SGH.PUBLIC.BAZA_KLIENTOW_MC (
  PESEL                         VARCHAR(11),
  IMIE                          VARCHAR,
  NAZWISKO                      VARCHAR,
  PLEC                          VARCHAR(1),
  DATA_URODZENIA                TIMESTAMP_NTZ,
  MIASTO_ZAMELDOWANIA           VARCHAR,
  ULICA_ZAMIESZKANIA            VARCHAR,
  NUMER_DOMU                    VARCHAR,
  GRUPA                         VARCHAR,
  ID_TARYFY                     NUMBER(3, 0),
  TEL_USED                      NUMBER(5, 0),
  TEL_SOLD                      NUMBER(5, 0),
  CZAS_W_MIESIACU               NUMBER(10, 2),
  CZAS_DZISIAJ                  NUMBER(10, 2),
  STATUS                        VARCHAR(1),
  LICZBA_PUNKTOW                NUMBER(5, 0),
  PESEL_RC                      NUMBER(1, 0),
  PESEL_GENDER                  VARCHAR(1),
  MIASTO_ZAMELDOWANIA_MATCHCODE VARCHAR
);

-- Ladowanie danych
COPY INTO SGH.PUBLIC.BAZA_KLIENTOW_MC
  FROM @SGH.PUBLIC.PUBLIC_S3_STAGE/baza_klientow_mc.csv
  FILE_FORMAT = (FORMAT_NAME = 'SGH.PUBLIC.CSV_BAZA_KLIENTOW_FMT')
  ON_ERROR = ABORT_STATEMENT;

-- Weryfikacja
SELECT COUNT(*) AS liczba_wierszy FROM SGH.PUBLIC.BAZA_KLIENTOW_MC;
SELECT * FROM SGH.PUBLIC.BAZA_KLIENTOW_MC LIMIT 10;


-- Ladowanie s3://sgh-dane/baza_klientow_www_mc.csv -> SGH.PUBLIC.BAZA_KLIENTOW_WWW_MC
-- (ten sam format pliku CSV_BAZA_KLIENTOW_FMT)

CREATE OR REPLACE TABLE SGH.PUBLIC.BAZA_KLIENTOW_WWW_MC (
  PESEL                          VARCHAR(11),
  IMIE                           VARCHAR,
  NAZWISKO                       VARCHAR,
  PLEC                           VARCHAR(1),
  DATA_URODZENIA                 TIMESTAMP_NTZ,
  MIEJSCE_ZAMIESZKANIA           VARCHAR,
  ULICA_ZAMIESZKANIA             VARCHAR,
  NUMER_DOMU                     VARCHAR,
  KOD_POCZTOWY                   VARCHAR(6),
  E_MAIL                         VARCHAR,
  MIEJSCE_ZAMIESZKANIA_MATCHCODE VARCHAR
);

COPY INTO SGH.PUBLIC.BAZA_KLIENTOW_WWW_MC
  FROM @SGH.PUBLIC.PUBLIC_S3_STAGE/baza_klientow_www_mc.csv
  FILE_FORMAT = (FORMAT_NAME = 'SGH.PUBLIC.CSV_BAZA_KLIENTOW_FMT')
  ON_ERROR = ABORT_STATEMENT;

SELECT COUNT(*) AS liczba_wierszy FROM SGH.PUBLIC.BAZA_KLIENTOW_WWW_MC;
SELECT * FROM SGH.PUBLIC.BAZA_KLIENTOW_WWW_MC LIMIT 10;
