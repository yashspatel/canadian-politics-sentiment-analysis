# Sentiment Analysis: Analyzing Canadian Political Discourse on Reddit in Real Time (ETL)

![Canadian politics sentiment: the Power BI dashboard comparing Reddit posts about the Trudeau and Poilievre governments](images/banner.png)

![How it works: Reddit, Lambda extraction, S3, Lambda cleaning and scoring, S3, Glue crawler, Athena, Power BI](images/how-it-works.png)

### Overview 
Welcome to the GitHub repository for the Reddit Sentiment Tracker: Canadian Politics Edition project. This end-to-end Sentiment Analysis project focuses on Canadian politics, analyzing sentiment from Reddit posts related to the Trudeau and Poilievre governments.

### Key Features
Live Data Fetching: The project is designed to fetch live data, ensuring that sentiment analysis is continually updated to reflect the most recent opinions on Reddit.

ETL Process: Leveraging ETL (Extract, Transform, Load) principles, the project seamlessly extracts data from Reddit, transforms it using the NLTK library for sentiment analysis, and loads it into AWS Athena for further analysis.

PowerBI Dashboard: A comprehensive PowerBI dashboard provides real-time insights into public sentiment towards Canadian political figures. The dashboard includes KPIs, extreme sentiments, and comparisons between Trudeau and Poilievre.

### Screenshots

<p float="left">
  <img src="https://raw.githubusercontent.com/yashspatel/canadian-politics-sentiment-analysis/main/Raw%20data.jpg" width="300" />
  <p>
    Raw Data: Scraped and stored in AWS S3.
  </p>
  <img src="https://github.com/yashspatel/canadian-politics-sentiment-analysis/blob/main/Transformed%20data.jpg" width="300" />
  <p>
    Transformed Data: Cleaned and transformed using pandas and nltk (VADER, punkt) and stored in AWS S3.
  </p>
  
</p>
<p float="left">
  <img src="https://github.com/yashspatel/canadian-politics-sentiment-analysis/blob/main/Dashboard.jpg" width="300" />
  <p>
    Dashboard: Designed and visualized in Microsoft PowerBI.
  </p>
</p>


### Technologies Used
[*AWS Lambda*](https://aws.amazon.com/lambda/)<br>
[*AWS S3*](https://aws.amazon.com/s3/)<br>
[*NLTK Library*](https://www.nltk.org/)<br>
[*PowerBI*](https://www.microsoft.com/en-us/power-platform/products/power-bi)<br>
[*AWS Athena*](https://aws.amazon.com/athena/)<br>

## *Contact*

To learn more about this project and others:

- [*Portfolio*](https://www.yashpatel.work/)
- [*LinkedIn*](https://www.linkedin.com/in/yashsanjaykumarpatel/)
- [*GitHub*](https://github.com/yashspatel)
- [*My Resume*](https://yashpatel.work/Resume.pdf) 
