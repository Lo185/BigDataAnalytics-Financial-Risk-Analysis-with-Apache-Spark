# Financial Risk Analysis with Apache Spark

## Project Overview

This project explores distributed computing and quantitative financial modelling for portfolio risk assessment using Apache Spark.

The objective is to estimate financial risk through Monte Carlo simulation, linear regression, Value at Risk (VaR), and Conditional Value at Risk (CVaR), using historical stock prices and major financial market indices.

The project also investigates the impact of market factor correlations on portfolio risk estimates by comparing correlated and independent market factor assumptions.

## Project Objectives

- Construct an investment portfolio consisting of three stocks.
- Process historical financial time-series data using Apache Spark.
- Model stock returns using major financial market indices.
- Estimate portfolio risk through Monte Carlo simulation.
- Compute Value at Risk (VaR) and Conditional Value at Risk (CVaR).
- Compare individual stock risk profiles.
- Investigate the impact of market factor dependence on portfolio risk.
- Assess distributed computational performance.

## Financial Data

The analysis uses five years of historical daily financial data.

### Portfolio Assets

The portfolio consists of three selected stocks.

### Market Factors

Three major financial market indices are considered:

- S&P 500
- Nasdaq 100
- Dow Jones Industrial Average

## Methodology

### 1. Data Collection and Preprocessing

- Historical financial data collection.
- CSV parsing and distributed data loading.
- Apache Spark Resilient Distributed Datasets (RDDs).
- Temporal alignment of stock and market index time series.
- Computation of two-week returns.

### 2. Financial Return Modelling

Linear regression is used to model the relationship between individual stock returns and financial market factors.

The market indices serve as explanatory variables for predicting stock returns.

### 3. Monte Carlo Simulation

Monte Carlo simulation is used to generate potential market scenarios and estimate the distribution of portfolio returns.

Two market factor assumptions are investigated:

- Correlated market factors using a multivariate normal distribution.
- Independent market factors using independently sampled historical factor return distributions.

### 4. Financial Risk Estimation

The project considers two fundamental financial risk measures:

**Value at Risk (VaR):** Estimates the loss threshold associated with a specified confidence level over a given investment horizon.

**Conditional Value at Risk (CVaR):** Estimates the expected loss in the tail of the distribution beyond the VaR threshold.

Both measures are evaluated using a two-week investment horizon.

### 5. Portfolio and Individual Stock Risk Analysis

- Portfolio-level VaR and CVaR estimation.
- Individual stock VaR and CVaR estimation.
- Comparative analysis of stock risk profiles.
- Assessment of portfolio diversification.
- Comparison of correlated and independent market scenarios.

### 6. Computational Performance

The project investigates the use of Apache Spark for distributed financial data processing and computationally intensive Monte Carlo simulations.

Execution runtimes are considered as part of the computational performance assessment.

## Technologies and Methods

- Apache Spark
- Resilient Distributed Datasets (RDDs)
- Monte Carlo Simulation
- Linear Regression
- Multivariate Normal Distribution
- Statistical Risk Modelling
- Financial Time-Series Analysis
- Distributed Computing

## Research and Application Areas

- Quantitative Finance
- Financial Risk Management
- Portfolio Risk Analysis
- Computational Finance
- Big Data Analytics
- Financial Engineering
- Statistical Modelling
- FinTech

## Academic Context

This project was developed as part of the Big Data Analytics course within the Master in Data Science programme at the University of Luxembourg, Summer Semester 2025.

## Disclaimer

This project is intended for academic and research purposes only and does not constitute financial or investment advice.
