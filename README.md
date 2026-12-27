# Automated Data Pipeline with Apache Airflow

**Replacing manual data loads with a scheduled process that checks its own work.**

If someone on your team exports, cleans and uploads the same data every day or week, that is time lost and a chance for mistakes. This project shows how I design a pipeline to do that work on a schedule and stop when something looks wrong.

## The business problem

A music streaming company (Sparkify, a fictional company) collects user activity and song data in cloud storage. Its analysts need that data in a warehouse, up to date and reliable, without anyone loading it by hand.

## What I designed

```
Raw files (Amazon S3)
   → Load into staging tables
   → Build the main activity table
   → Build users, songs, artists and time tables
   → Check data quality
   → Ready for analysis
```

| Design choice | Why it matters to a business |
|---|---|
| Runs every hour on a schedule | Reports don't wait for someone to remember a task |
| Each step waits for the one before it | Incomplete data doesn't move forward |
| Quality checks at the end | Empty tables or missing values stop the run, instead of reaching a report |
| Reusable building blocks | New data sources can be added without starting again |
| Every step is logged | When something fails, you can see where |

**Tools:** Apache Airflow, Amazon Redshift, Amazon S3, Docker, Python and SQL

## How this applies to your business

- **Finance:** daily transactions loaded and checked before the morning report
- **Retail:** sales and stock combined from several systems
- **Operations:** regular exports replaced with a scheduled process
- **Any team with spreadsheets:** fewer manual steps and fewer copy-and-paste errors

## What I would add for a production client

- Load only new records, instead of rebuilding the tables on every run
- Keep one record per user and artist, removing repeats from the source data
- Automatic retries, with email or Slack alerts on failure
- Quality checks on every table, not only the main one
- Passwords and access settings kept in a secrets manager
- Automated tests before each release

## Project status

This began as course work and was reviewed and corrected in December 2026. The pipeline loads in Airflow 2.6, and its steps and quality checks were tested with a simulated database, not a live Redshift warehouse. Setup details and the data model are in the [technical notes](docs/technical-notes.md).

| Location | Contents |
|---|---|
| `dags/final_project.py` | The pipeline and the order of its steps |
| `plugins/operators/` | Reusable components for loading and checking data |
| `plugins/helpers/` | SQL that builds each table |
| `create_table.py` | Creates the warehouse tables |

## About this project

Built for Udacity's Data Engineering with AWS Nanodegree, using course-provided data. It is a demonstration, not client work.

## Work with me

I'm Babs (Tunde Rahman), a data analytics consultant and CBAP-certified business analyst based in Calgary, Canada.

[babsanalytics.com](https://babsanalytics.com) · [LinkedIn](https://linkedin.com/in/tundehassanrahman)
