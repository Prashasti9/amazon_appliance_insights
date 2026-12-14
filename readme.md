# amazon_appliance_insights
DSAI 694 Distributed Computing · Group Project, Task 2 and Task 3

We have built a Spark RDD pipeline that runs on Databricks and GCP. It cleans the Amazon appliances reviews and joins them with their respective product metadata. 


## Contents
- [Team Members](#team-members)
- [Problem Statement](#problem-statement)
  - [Analysis Goals](#analysis-goals)
- [Data Sources](#data-sources)
- [Data Description](#data-description)
- [Schema](#schema)
- [Repo Structure](#repo-structure)
- [Outputs](#outputs)
- [Task 3: EDA and Efficiency](#task-3-eda-and-efficiency)

## Team Members

| Name | GitHub | Task 2 contribution | Task 3 contribution |
|---|---|---|---|
| Anupama Rathod | [tanwar98anupama](https://github.com/tanwar98anupama) | GCP project, bucket and service account key | Negative reviews notebook (`06`), report |
| Prashasti Srivastava | [Prashasti9](https://github.com/Prashasti9) | GitHub repo, Databricks Git folder, `requirements.txt`, join notebook (`03`) | Complaint terms notebook (`08`), README, final run |
| Jagriti Bisen | [JagritisCode](https://github.com/JagritisCode) | Reviews RDD notebook (`01`) | Brand trends notebook (`07`), cluster specification |
| Aditya Verma | [a6itya](https://github.com/a6itya) | Metadata RDD notebook (`02`) | Price vs rating notebook (`05`) |
| Yash Tiwari | [yshtiwa](https://github.com/yshtiwa) | README and documentations, final checks | Brand satisfaction notebook (`04`) |

## Problem Statement
Our goal is to understand customer satisfaction and product performance on Amazon, focusing on the "Appliances" category. To do this, we joined customer reviews with product information to identify patterns. We used Spark for distributed computing, Databricks for development, and GCP for storage and processing. In Task 2 we cleaned both datasets and joined them. In Task 3 we ran the analysis on the joined data and also improved the efficiency of our Spark code.

## Analysis Goals
- Which appliance brands (the store field) have the highest customer satisfaction?
- Do more expensive appliances receive better ratings? (About half of the products have no price, so this uses only products with a price.)
- Which appliance products receive the most negative reviews?
- How has customer satisfaction changed over time for different appliance brands?
- Which words appear most often in negative reviews?

In Task-2 we have used these Spark operations: map, filter, distinct, reduceByKey and join. We also used Spark RDDs for data cleaning, joining, and save the processed data to GCP as JSONL text files.

In Task 3 we have used flatMap, sortBy, reduceByKey, groupByKey, mapValues, join and broadcast for the analysis, and cache, coalesce and repartition in order to improve efficiency.


## Data Sources

Both datasets come from [Amazon Reviews 2023](https://amazon-reviews-2023.github.io/) by McAuley Lab, "Appliances" category.

| Dataset | File | Records | Size | Download |
| --- | --- | --- | --- | --- |
| Customer reviews | `Appliances.jsonl` | 2,128,605 | 896 MB | [Hugging Face](https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023) |
| Product metadata | `meta_Appliances.jsonl` | 94,327 | 272 MB | [Hugging Face](https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023) |

Both datasets are downloadable files on Hugging Face, these are static data collected from 2005 to 2023. The raw files are not added in the repository, they are directly stored in our GCP bucket i.e. at `gs://amazon_appliance/raw/`

## Data Description

**Customer reviews:** Every line item is a distinct review which includes a star rating from 1 to 5, title and text of the review, the product IDs (`asin`, `parent_asin`), timestamp (Unix milliseconds), the number of helpful votes and whether the purchase was verified. 

**Product metadata:** Every line item is a unique product which includes the product title, store (which we use as the brand), price, average rating, number of ratings, features, description, categories and other details.

**Join Key:** The datasets join on `parent_asin` (10 char string), and the relationship is 1:many, because one product can have many reviews. We have used an inner join.

### Data quality

| Check | Reviews | Metadata |
| --- | --- | --- |
| Exact duplicate lines | 22,656 (removed) | 0 |
| Missing or invalid join key | 0 | 0 |
| Duplicate product IDs | n/a | 0 |
| Values out of range | 0 ratings outside 1 to 5 | 0 ratings outside 1.0 to 5.0 |
| Missing values | n/a | `price` 47,601, `store` 916, `title` 9 (all missing values kept as `null`) |
| Join coverage | Every reviewed product (94,319) has a metadata record | 8 products with no reviews |

## Schema

### Raw reviews (`Appliances.jsonl`)

| Field | Type | Description |
| --- | --- | --- |
| `asin` | string | ID of the exact product variant |
| `parent_asin` | string | ID of the parent product. **Join key** |
| `rating` | double | Star rating, 1.0 to 5.0 |
| `title` | string | Review title |
| `text` | string | Review body |
| `timestamp` | long | Review time |
| `helpful_vote` | long | Number of helpful votes |
| `verified_purchase` | boolean | Whether the purchase was verified |
| `user_id` | string | Reviewer ID (dropped in cleaning) |
| `images` | array | Attached images (dropped in cleaning) |

### Raw metadata (`meta_Appliances.jsonl`)

| Field | Type | Description |
| --- | --- | --- |
| `parent_asin` | string | ID of the parent product. **Join key** |
| `title` | string | Product name |
| `store` | string | Store name (Brand) |
| `price` | double | Price in US dollars |
| `average_rating` | double | Average rating on the product page |
| `rating_number` | long | Number of ratings |
| `main_category` | string | Main category |
| `categories` | array | Category hierarchy |
| `features` | array | Bullet points of features |
| `description` | array | Product description |
| `details` | struct | Product details |
| `subtitle` | string | Product subtitle |
| `author` | struct | Author details |
| `bought_together` | string | Recommended bundles |
| `images` | array | Product images |
| `videos` | array | Product videos |

### Joined output (`processed/joined/`)

| Field | Type | Source |
| --- | --- | --- |
| `parent_asin` | string | Join key |
| `asin` | string | Review |
| `rating` | double | Review |
| `review_title` | string | Review `title` |
| `text` | string | Review |
| `timestamp` | long | Review |
| `helpful_vote` | long | Review |
| `verified_purchase` | boolean | Review |
| `product_title` | string | Metadata `title` |
| `store` | string | Metadata |
| `price` | double or null | Metadata |
| `average_rating` | double | Metadata |

Both datasets have a title field, so during the join we rename them to review_title and product_title. `rating` is one customer's rating and `average_rating` is the product's overall rating. We only keep the first five metadata fields after cleaning.


## Repo Structure

```
amazon_appliance_insights/
├── 01_create_reviews_rdd.ipynb
├── 02_create_metadata_rdd.ipynb
├── 03_join_write_appliance_rdds.ipynb
├── 04_eda_brand_satisfaction.ipynb
├── 05_eda_price_vs_rating.ipynb
├── 06_eda_negative_reviews.ipynb
├── 07_viz_brand_trends_over_time.ipynb
├── 08_eda_complaint_terms.ipynb
├── requirements.txt
├── .gitignore
└── readme.md
```

Run the notebooks in order: **01 → 02 → 03 → 04 → 05 → 06 → 07 → 08**. Here Notebooks 01 to 03 create the processed data. While notebooks 04 to 08 read `processed/joined/`

| Order | Notebook | What it does | Input | Output |
| --- | --- | --- | --- | --- |
| 1 | `01_create_reviews_rdd.ipynb` | Loads the reviews, removes duplicates and masks all the personal information (emails and phone numbers and user_id) | `raw/Appliances.jsonl` | `processed/reviews_clean/` |
| 2 | `02_create_metadata_rdd.ipynb` | Loads the product metadata, runs checks for bad records (none found) and keeps the five fields needed for the join| `raw/meta_Appliances.jsonl` | `processed/meta_clean/` |
| 3 | `03_join_write_appliance_rdds.ipynb` | Joins reviews and metadata to `parent_asin` and verifies the saved row count | `processed/reviews_clean/`, `processed/meta_clean/` | `processed/joined/` |

Each notebook saves the output to our GCP bucket using `saveAsTextFile()`.

## Outputs

| Stage | Records |
| --- | --- |
| Raw reviews | 2,128,605 |
| Cleaned reviews (duplicates removed) | 2,105,949 |
| Cleaned products | 94,327 |
| Joined records | 2,105,949 |

Since the notebook outputs are not saved on GitHub, these are the counts from our run on Cluster 3.

## Task 3: EDA and Efficiency

All Task 3 notebooks uses RDDs only and read `gs://amazon_appliance/processed/joined/` from our GCP bucket.

| Order | Notebook | Question | Efficiency change | Owner |
| --- | --- | --- | --- | --- |
| 4 | `04_eda_brand_satisfaction.ipynb` | Which brands have the highest customer satisfaction? | reduceByKey instead of groupByKey | Yash Tiwari |
| 5 | `05_eda_price_vs_rating.ipynb` | Do more expensive appliances receive better ratings? | Filter out missing prices and keep only (price band, rating) before the shuffle | Aditya Verma |
| 6 | `06_eda_negative_reviews.ipynb` | Which products have the highest percentage of negative reviews? | cache() for an RDD used more than once | Anupama Rathod |
| 7 | `07_viz_brand_trends_over_time.ipynb` | How did ratings change over time for the top five brands? | Broadcast variable instead of a regular join | Jagriti Bisen |
| 8 | `08_eda_complaint_terms.ipynb` | Which words appear most in negative reviews? | coalesce() instead of repartition() | Prashasti Srivastava |

Each notebook has a markdown cell at the top with the goal, the input path and the cluster settings, and a markdown cell that explains its efficiency change and its result. The notebook outputs are not saved on GitHub, and the results are in our report.

### Cluster

| Setting | Value |
| --- | --- |
| Name | amazon_appliance_insights Cluster 3 |
| Access mode | Dedicated (single user or group: amazon_appliance_insights) |
| Runtime | 18 LTS (Scala 2.13, Spark 4.1.0) |
| Node type | n2-standard-4 (16 GB, 4 cores), single node, no workers |
| Auto termination | After 10 minutes of inactivity |
| Spark configuration changes | None |
| Autoscaling | Off |
| Libraries | `requirements.txt` from this Git folder, installed as a cluster library (`plotly`) |

| Order | Notebook | Question | Efficiency change | Result (Cluster 3) | Owner |
| --- | --- | --- | --- | --- | --- |
| 4 | `04_eda_brand_satisfaction.ipynb` | Which brands have the highest customer satisfaction? | reduceByKey instead of groupByKey | 4.7 s to 3.9 s | Yash Tiwari |
| 5 | `05_eda_price_vs_rating.ipynb` | Do more expensive appliances receive better ratings? | Filter out missing prices and keep only (price band, rating) before the shuffle | 51.9 s to 13.5 s | Aditya Verma |
| 6 | `06_eda_negative_reviews.ipynb` | Which products have the highest percentage of negative reviews? | cache() for an RDD used more than once | 25.48 s to 1.49 s | Anupama Rathod |
| 7 | `07_viz_brand_trends_over_time.ipynb` | How did ratings change over time for the top five brands? | Broadcast variable instead of a regular join | 15.17 s to 10.38 s | Jagriti Bisen |
| 8 | `08_eda_complaint_terms.ipynb` | Which words appear most in negative reviews? | coalesce() instead of repartition() | 20.9 s to 13.0 s | Prashasti Srivastava |