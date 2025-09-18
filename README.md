# Property Sales Analysis in Melbourne VIC

## Repository Outline
```
1. README.md - Overview of the project
2. DAG.py - Python file containing DAG code for data fetching, data normalization and cleaning, and automatic posting to ElasticSearch-Kibana
3. DAG_graph.png - Diagram of the DAG workflow
4. data_raw.csv - Pre-processed raw data
5. data_clean.csv - Post-processed cleaned data
6. GX.ipynb - Notebook containing data validation process using Great Expectations
7. DDL.txt - Python syntax for inserting the dataset into a PostgreSQL database
8. Images - Contains screenshots of each plot in the Kibana dashboard report (dashboard in Indonesian)
```

## Problem Background

Property sales in Melbourne have experienced slow growth. Although largely stagnant, according to realestate.com, some Melbourne suburbs have seen modest annual and quarterly increases. Therefore, it is necessary to understand the internal and external characteristics of properties sold and the sales methods used in these suburbs. Understanding this information is expected to help develop property sales strategies for the company.

## Project Output
The outputs of this project are:
> 1. A dashboard report showing characteristics of properties that sell frequently versus those that do not. These characteristics include house specifications, suburb, distance to the city, property agency, etc.
> 2. Sales strategy recommendations for marketing and sales teams. In the future, for property developers, these insights can provide a general view of the ideal house specifications to build.

## Data
```
Data source: Kaggle.com
URL: https://www.kaggle.com/datasets/amalab182/property-salesmelbourne-city
Number of columns: 22
Number of rows: 18,395
Missing values: There are missing values in the columns BuildingArea, YearBuilt, CouncilArea, Landsize, Car, Bathroom, Bedroom2, Longitude, Latitude, Regionname, Propertycount, Postcode, Distance.
```

## Method
1. Python syntax to create tables and insert data into PostgreSQL.
2. Python syntax for an Airflow DAG to automate data fetching, data normalization and post the cleaned data to ElasticSearch.
3. Great Expectations for data validation and ensuring the quality of cleaned data.
4. Kibana for creating dashboard visualizations based on cleaned data.
5. Docker to integrate all tools.

## Stacks
```
Programming language:
1. Python

Libraries:
1. Pandas
2. Numpy
3. Psycopg2
4. Airflow
5. ElasticSearch
6. Great Expectations

Tools:
1. Docker Desktop
2. Apache Airflow
3. ElasticSearch - Kibana Visualization
4. PostgreSQL
```

## Reference

1. https://www.kaggle.com/datasets/amalab182/property-salesmelbourne-city
2. https://www.researchgate.net/publication/387452626_Analysing_Melbourne's_Property_Market_Dynamics_A_Hedonic_Price_Prediction_Approach_Using_Real_Estate_Data
3. https://www.openagent.com.au/suburb-profiles/
4. https://www.forbes.com/advisor/au/personal-finance/property-market-update/
5. https://www.abs.gov.au/census/find-census-data/quickstats/2021/2011