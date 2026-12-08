# 5-Member Presentation & Video Speech Script
## AI-Assisted Social Media Sentiment Analysis Using Hadoop and Apache Spark

- **Total Duration**: ~**6 minutes 30 seconds**
- **Format**: 5 speakers (word-for-word spoken script + on-screen cues)

---

## Speaker 1: Team Introduction, Big Data Basics & Project Brief (`0:00 – 1:30` | 1.5 mins)

**On Screen**: Title slide / `README.md` in Google Antigravity + `Tweets.csv` inspection summary.

> "Good morning/afternoon everyone. We are a team of five students presenting our Big Data Engineering project titled **'AI-Assisted Social Media Sentiment Analysis Using Hadoop and Apache Spark.'**
>
> Before we dive in, let me quickly introduce our team: I am **[Member 1 Name]**, and with me are **[Member 2 Name]**, **[Member 3 Name]**, **[Member 4 Name]**, and **[Member 5 Name]**.
>
> So, first—**what is Big Data?** In simple terms, Big Data refers to datasets that are too large, too fast-changing, or too unstructured for traditional tools like Excel or single-machine scripts to store and process efficiently. It is commonly described using the **Vs of Big Data**: **Volume** (massive amounts of data), **Velocity** (data arriving continuously in real time, like social media posts), **Variety** (unstructured text, timestamps, metadata, emojis), **Veracity** (noisy, messy, duplicate data), and **Value** (turning that raw noise into useful business insights).
>
> **About our project**: Every day, travelers tweet thousands of opinions about airlines—ranging from flight delays and lost luggage to great customer service. Our objective is to build a **genuine, end-to-end Big Data pipeline**—not a fake simulation—using the **Twitter US Airline Sentiment dataset (`Tweets.csv`)**, which contains **14,640 raw tweets** across six major US airlines.
>
> Our pipeline stores the raw data in **Hadoop HDFS**, cleans and analyzes it using **Apache Spark (PySpark)**, optimizes the code with **transparent AI assistance**, and presents actionable insights in an interactive **Plotly and Streamlit dashboard**. Now I'll hand it over to **[Member 2 Name]** to explain Hadoop."

---

## Speaker 2: What Is Hadoop, How & Where It Is Used (`1:30 – 2:30` | 1 min)

**On Screen**: Terminal showing `jps`, `hdfs dfs -ls /social_media_sentiment`, `hdfs dfs -head /social_media_sentiment/raw/Tweets.csv`, and HDFS NameNode Web UI (`http://localhost:9870`).

> "Thank you, **[Member 1 Name]**. I will explain **Apache Hadoop** and how we used it in our project.
>
> **What is Hadoop?** Apache Hadoop is an open-source Big Data framework designed to store and process huge datasets reliably across clusters of commodity computers. Its core storage engine is **HDFS—the Hadoop Distributed File System**.
>
> **How does HDFS work?** HDFS splits large files into blocks (typically 128 MB each) and stores them across worker machines called **DataNodes**, while a master process called the **NameNode** keeps track of the directory structure and where every block lives—supported by a **SecondaryNameNode** for metadata checkpoints.
>
> **Where is Hadoop used?** Industries use Hadoop in banking for fraud detection, e-commerce for clickstream logs, telecom for call-detail records, and social media analytics for archiving massive streams of user posts.
>
> **In our project**, we configured genuine **Apache Hadoop 3.3.6** inside WSL2 Ubuntu with live NameNode, DataNode, and SecondaryNameNode daemons. We created `/social_media_sentiment/raw`, `/processed`, and `/output` in HDFS, uploaded `Tweets.csv` (**3,421,431 bytes**), read records directly from HDFS, and verified retrieved files with matching **SHA-256 checksums**. Now **[Member 3 Name]** will explain Apache Spark, YARN, and our technology stack."

---

## Speaker 3: Apache Spark, YARN & Other Technologies (`2:30 – 4:00` | 1.5 mins)

**On Screen**: `src/preprocessing/tweet_cleaner.py`, `src/analytics/sentiment_analyzer.py`, and `AI_Assistance_Documentation.md` (benchmark `36.281s -> 28.493s`).

> "Thank you, **[Member 2 Name]**. Let's look at **Apache Spark**, **YARN**, and the rest of our technology stack.
>
> **What is Apache Spark?** Apache Spark is a fast, unified distributed computing engine for Big Data. Unlike older Hadoop MapReduce—which writes intermediate results back to disk after every step—Spark processes data **in memory**, making iterative cleaning, SQL queries, and analytics dramatically faster. In our project, we used **Apache Spark 3.5.3** with **PySpark** (Python API) to connect directly to `hdfs://localhost:9000`, enforce a strict schema, deduplicate `14,640` rows down to **14,485 unique tweets**, normalize noisy tweet text, tokenize words, remove stopwords, and run **five analytical aggregations**, saving results back to HDFS in columnar **Parquet** format.
>
> **What is YARN?** **YARN** stands for *Yet Another Resource Negotiator*. In a multi-node production Hadoop cluster, YARN acts as the cluster's resource manager—allocating CPU and memory containers to Spark and MapReduce jobs so multiple teams can share one cluster safely. On our single-node WSL2 setup, Spark runs in `local[*]` mode directly on top of HDFS, and the exact same PySpark code can be submitted to YARN (`--master yarn`) without changing our business logic.
>
> **Other key technologies we used**:
> - **WSL2 (Ubuntu 24.04)** and **OpenJDK 11** to provide a reliable Linux runtime on Windows.
> - **Python 3.12**, **PyArrow**, and **pytest** (with 10 automated unit, integration, and dashboard tests passing).
> - **Google Antigravity (AI Assistance)** for code review and measured optimization—reducing pipeline runtime from **36.281s to 28.493s (21.5% faster)** while preserving **100% identical SHA-256 outputs**.
> - **Plotly and Streamlit** for visualization. Now **[Member 4 Name]** will demonstrate the live dashboard."

---

## Speaker 4: Live Dashboard Demonstration (`4:00 – 5:30` | 1.5 mins)

**On Screen**: Browser open at `http://localhost:8501` (`streamlit run dashboard/app.py`).

> "Thank you, **[Member 3 Name]**. I will now walk through our interactive **Plotly and Streamlit dashboard**, which reads directly from the real outputs generated by PySpark.
>
> At the top, we display **five KPI cards** summarizing the `14,485` cleaned tweets: **2,333 Positive tweets (16.11%)**, **9,084 Negative tweets (62.71%)**, and **3,068 Neutral tweets (21.18%)**.
>
> Below the KPIs, we have **six interactive Plotly visualizations** with hover tooltips:
> 1. First, the **Sentiment Distribution Donut Chart**, clearly highlighting that over 62% of tweets are negative.
> 2. Second and third, the **Airline-Wise Grouped Bar Chart** and **Stacked Bar Chart**—which also includes a **100% Share toggle**—comparing all six airlines. Here we see **US Airways** has the highest negative rate at **77.69%**, while **Virgin America** leads in positive sentiment at **30.16%**.
> 3. Fourth, the **Daily Sentiment Trend Line Chart**, showing tweet volume surging on **February 22–23, 2015**, peaking at **3,511 tweets** on February 23.
> 4. Fifth and sixth, the **Top Frequently Discussed Words Chart** and **Top Negative Complaint Reasons Chart**, showing **Customer Service Issue (31.73%)** and **Late Flight (18.20%)** as the biggest drivers of dissatisfaction.
>
> *(Demonstrate sidebar filters live)* On the left sidebar, all visualizations, KPIs, and the **Dynamic Insights** panel recalculate live whenever we filter by **Airline**, **Sentiment Category**, or **Date Range**—for example, selecting only **Virgin America** immediately updates total tweets to **504** and recalculates all charts.
>
> Now I hand over to **[Member 5 Name]** for our conclusion and acknowledgements."

---

## Speaker 5: Conclusion & Acknowledgements (`5:30 – 6:30` | 1 min)

**On Screen**: Insights summary / Final Report title slide.

> "Thank you, **[Member 4 Name]**.
>
> **To conclude**, our project successfully demonstrates a genuine, end-to-end Big Data pipeline combining **Hadoop HDFS** storage, **PySpark** distributed cleaning and analytics, **AI-assisted optimization**, and **Plotly/Streamlit** visualization. From analyzing `14,485` unique airline tweets, we learned that customer sentiment is heavily skewed negative (**62.71%**), driven primarily by **customer service issues** and **flight delays**, with legacy carriers facing sharper criticism than smaller carriers like Virgin America.
>
> **Acknowledgements**: On behalf of all five team members, we sincerely thank our faculty guide, **[Professor / Guide Name]**, and our **[Department / College Name]** for their guidance and support throughout this project. We also thank the open-source communities behind **Apache Hadoop**, **Apache Spark**, **Plotly**, **Streamlit**, and **Hugging Face**, as well as **Google Antigravity** for accelerating our debugging, optimization, and testing workflow.
>
> Thank you all for your time. We are now happy to answer any questions!"
