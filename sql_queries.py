
import configparser


# Read dwh.cfg
config = configparser.ConfigParser()
config.read_file(open('dwh.cfg'))
IAM_ROLE = config.get('IAM_ROLE', 'IAM_ROLE')


# Extract configuration values
DWH_DB = config.get("CLUSTER", "DWH_DB")
DWH_DB_USER = config.get("CLUSTER", "DWH_DB_USER")
DWH_DB_PASSWORD = config.get("CLUSTER", "DWH_DB_PASSWORD")
DWH_PORT = config.get("CLUSTER", "DWH_PORT")
HOST = config.get("CLUSTER", "HOST")
IAM_ROLE = config.get("IAM_ROLE", "IAM_ROLE")  # Load IAM_ROLE

# Ensure DWH_PORT is an integer
DWH_PORT = DWH_PORT.strip('"')  # Remove quotes if present
DWH_PORT = int(DWH_PORT)

# IAM_ROLE='arn:aws:iam::814212736599:role/myRedshiftRole_babs'

# Create connection string
conn_string = "postgresql://{}:{}@{}:{}/{}".format(DWH_DB_USER, DWH_DB_PASSWORD, HOST, DWH_PORT, DWH_DB)
print("Connection String:", conn_string)

# DROP TABLES

#--------------------------------------------------------------------------------------------------------------
# 1. dropping tables if they exist
#--------------------------------------------------------------------------------------------------------------

staging_events_table_drop = "DROP TABLE IF EXISTS staging_events"
staging_songs_table_drop = "DROP TABLE IF EXISTS staging_songs"
songplay_table_drop = "DROP TABLE IF EXISTS songplays"
user_table_drop = "DROP TABLE IF EXISTS users"
song_table_drop = "DROP TABLE IF EXISTS songs"
artist_table_drop = "DROP TABLE IF EXISTS artists"
time_table_drop = "DROP TABLE IF EXISTS time"

# CREATE TABLES

#--------------------------------------------------------------------------------------------------------------
# 2. creating tables
#--------------------------------------------------------------------------------------------------------------

# staging_events_table_create = (
# """
#     CREATE TABLE "staging_events" (
#         artist varchar(256),
#         auth varchar(256),
#         firstname varchar(256),
#         gender varchar(256),
#         iteminsession int4,
#         lastname varchar(256),
#         length numeric(18,0),
#         "level" varchar(256),
#         location varchar(256),
#         "method" varchar(256),
#         page varchar(256),
#         registration numeric(18,0),
#         sessionid int4,
#         song varchar(256),
#         status int4,
#         ts int8,
#         useragent varchar(256),
#         userid int4
#     );
# """)

# staging_songs_table_create = ("""
#     CREATE TABLE "staging_songs" (
#         num_songs int4,
#         artist_id varchar(256),
#         artist_name varchar(512),
#         artist_latitude numeric(18,0),
#         artist_longitude numeric(18,0),
#         artist_location varchar(512),
#         song_id varchar(256),
#         title varchar(512),
#         duration numeric(18,0),
#         "year" int4                                              
#     );
# """)

# songplay_table_create = (""" 
#     CREATE TABLE "songplays" (
#         playid varchar(32) NOT NULL,
#         start_time timestamp NOT NULL,
#         userid int4 NOT NULL,
#         "level" varchar(256),
#         songid varchar(256),
#         artistid varchar(256),
#         sessionid int4,
#         location varchar(256),
#         user_agent varchar(256),
#         CONSTRAINT songplays_pkey PRIMARY KEY (playid)
#     ); 
# """)

# user_table_create = ("""
#     CREATE TABLE "users"(
#         userid int4 NOT NULL,
#         first_name varchar(256),
#         last_name varchar(256),
#         gender varchar(256),
#         "level" varchar(256),
#         CONSTRAINT users_pkey PRIMARY KEY (userid)
#     )
# """)

# song_table_create = ("""
#     CREATE TABLE "songs" (
#         songid varchar(256) NOT NULL,
#         title varchar(512),
#         artistid varchar(256),
#         "year" int4,
#         duration numeric(18,0),
#         CONSTRAINT songs_pkey PRIMARY KEY (songid)    
#     )
# """)

# artist_table_create = ("""
#     CREATE TABLE "artists" (
#         artistid varchar(256) NOT NULL,
#         name varchar(512),
#         location varchar(512),
#         lattitude numeric(18,0),
#         longitude numeric(18,0)
#     )
# """)


# time_table_create = ("""
#     CREATE TABLE "time" (
#         start_time timestamp NOT NULL,
#         "hour" int4,
#         "day" int4,
#         week int4,
#         "month" varchar(256),
#         "year" int4,
#         weekday varchar(256),
#         CONSTRAINT time_pkey PRIMARY KEY (start_time)   
#     )
# """)

staging_events_table_create = (
"""
    CREATE TABLE "staging_events" (
        artist CHARACTER VARYING (MAX),
        auth CHARACTER VARYING (10),
        firstName CHARACTER VARYING (10),
        gender CHARACTER  (4), 
        iteminSession SMALLINT,
        lastName CHARACTER VARYING (9),
        length DOUBLE PRECISION,
        level CHARACTER  (4),
        location CHARACTER VARYING (46),
        method CHARACTER VARYING (3),
        page CHARACTER VARYING (16),
        registration BIGINT,
        sessionId SMALLINT,
        song CHARACTER VARYING (MAX),
        status SMALLINT,
        ts BIGINT,
        userAgent CHARACTER VARYING (139),
        userId SMALLINT
    );
""")

staging_songs_table_create = ("""
    CREATE TABLE "staging_songs" (
        num_songs  SMALLINT,
        artist_id CHARACTER (18),
        artist_latitude DOUBLE PRECISION,
        artist_longitude DOUBLE PRECISION,
        artist_location CHARACTER VARYING (276),
        artist_name CHARACTER VARYING (358), 
        song_id CHARACTER (18),      
        title CHARACTER VARYING (180),       
        duration DOUBLE PRECISION,
        year SMALLINT                                                
    );
""")

songplay_table_create = (""" 
    CREATE TABLE "songplays" (
        start_time TIMESTAMP,
        user_id SMALLINT,
        level CHARACTER (4),
        song_id CHARACTER (18),
        artist_id CHARACTER (18),
        session_id SMALLINT,
        location CHARACTER VARYING (46), 
        user_agent CHARACTER VARYING (139)
    ); 
""")

user_table_create = ("""
    CREATE TABLE "users"(
        user_id SMALLINT,
        first_name CHARACTER VARYING (10),
        last_name CHARACTER VARYING (9),
        gender CHARACTER (4),
        level CHARACTER VARYING (4)
    )

""")

song_table_create = ("""
    CREATE TABLE "songs" (
        song_id CHARACTER (18),
        title CHARACTER VARYING (500),
        artist_id CHARACTER (18),
        year SMALLINT,
        duration DOUBLE PRECISION     
    )
""")

artist_table_create = ("""
    CREATE TABLE "artists" (
        artist_id CHARACTER VARYING(18),
        name CHARACTER VARYING (500),
        location CHARACTER VARYING (MAX),
        latitude DOUBLE PRECISION,
        longitude DOUBLE PRECISION
    )
""")


time_table_create = ("""
    CREATE TABLE "time" (
        start_time TIMESTAMP PRIMARY KEY,
        hour SMALLINT,
        day SMALLINT, 
        week SMALLINT,
        month SMALLINT,
        year SMALLINT, 
        weekday SMALLINT        
    )
""")


# QUERY LISTS

#--------------------------------------------------------------------------------------------------------------
# 5.query list
#--------------------------------------------------------------------------------------------------------------

create_table_queries = [staging_events_table_create, staging_songs_table_create, songplay_table_create, user_table_create, song_table_create, artist_table_create, time_table_create]
drop_table_queries = [staging_events_table_drop, staging_songs_table_drop, songplay_table_drop, user_table_drop, song_table_drop, artist_table_drop, time_table_drop]





