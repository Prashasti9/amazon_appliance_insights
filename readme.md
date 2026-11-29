# amazon_appliance_insights
DSAI 694 - Distributed Computing · Group Project, Task 2

We built a Spark RDD pipeline that runs on Databricks and GCP that cleans Amazon appliances reviews and joins them with their respective product metadata. 


## Contents
- [Team Members](#team-members)
- [Problem Statement](#problem-statement)
  - [Analysis Goals](#analysis-goals)
- [Data Sources](#data-sources)
- [Data Description](#data-description)
- [Schema](#schema)
- [Repo Structure](#repo-structure)
- [Outputs](#outputs)

## Team Members

| Name | GitHub | Task 2 contribution |
|---|---|---|
| Anupama Rathod | [tanwar98anupama](https://github.com/tanwar98anupama) | GCP project, bucket and service account key |
| Prashasti Srivastava | [Prashasti9](https://github.com/Prashasti9) | GitHub repo, Databricks Git folder, `requirements.txt`, join notebook (`03`) |
| Jagriti Bisen | [JagritisCode](https://github.com/JagritisCode) | Reviews RDD notebook (`01`) |
| Aditya Verma | [a6itya](https://github.com/a6itya) | Metadata RDD notebook (`02`) |
| Yash Tiwari | [yshtiwa](https://github.com/yshtiwa) | README and documentations, final checks |

## Problem Statement
Our goal is to understand customer satisfaction and product performance on Amazon, focusing on the "Appliances" category. To do this, we join customer reviews with product information to identify patterns. We used Spark for distributed computing, Databricks for development, and GCP for storage and processing. So far we have cleaned both datasets and joined them. For the next phase we will run the analysis and tune Spark configurations to improve performance.

## Analysis Goals
- Which appliance brands (the store field) have the highest customer satisfaction?
- Do more expensive appliances receive better ratings? (About half of the products have no price, so this uses only products with a price.)
- Which appliance products receive the most negative reviews?
- How has customer satisfaction changed over time for different appliance brands?

In this phase we have uses these Spark operations: map, filter, distinct, reduceByKey and join. We also used Spark RDDs for data cleaning, joining, and save the processed data to GCP as JSONL text files.

In the next phase we are going to use flatMap, sortBy, aggregateByKey, groupByKey and mapValues for the analysis, and tune Spark configurations to improve performance.


## Data Sources

Both datasets come from [Amazon Reviews 2023](https://amazon-reviews-2023.github.io/) by McAuley Lab, "Appliances" category.

| Dataset | File | Records | Size | Download |
| --- | --- | --- | --- | --- |
| Customer reviews | `Appliances.jsonl` | 2,128,605 | 896 MB | [Hugging Face](https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023) |
| Product metadata | `meta_Appliances.jsonl` | 94,327 | 272 MB | [Hugging Face](https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023) |

Both datasets are downloadable files on Hugging Face, these are static data collected from 2005 to 2023. The raw files are not added in the repository, they are directly stored in our GCP bucket at `gs://amazon_appliance/raw/`.

## Data Description

**Customer reviews:** Every line item is a unique review which includes a star rating from 1 to 5, title and text of the review, the product IDs (`asin`, `parent_asin`), timestamp (Unix milliseconds), the number of helpful votes and wheteher the purchase was verified. 

**Product metadata:** Every line item is a unique product which includes the product title, store (which we use as the brand), price, average rating, number of ratings, features, description, categories and other details.

**Join Key:** The datasets join on `parent_asin` (10 char string), The relationship is 1:many, because one product can have many reviews. We use an inner join.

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
├── requirements.txt
├── .gitignore
└── README.md
```

Run the notebooks in order: **01 → 02 → 03**.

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

The notebook outputs are not saved on GitHub, so these are the counts from our run on Cluster 3.