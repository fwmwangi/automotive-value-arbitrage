# The Value Arbitrage Engine: From Middleman to Market-Maker

**Author:** Francis Wairimu  
**Role:** Data Scientist & Sales Opps  
**Industry Focus:** Automotive Startups, E-commerce, & Vehicle Logistics  

##  The Problem: The Brokerage Trap

Many automotive marketplaces and startups in emerging markets operate on a low-margin, high-burn "brokerage" model. They act as passive middlemen, connecting buyers and sellers for a nominal 2% to 5% commission. 

The harsh reality? This model demands massive marketing expenditure to maintain volume and is notoriously difficult to sustain purely on investor capital. To achieve true profitability and sustainability, startups must evolve.

## The Solution: Value Arbitrage

Instead of settling for a middleman fee, what if the business acted as an **active market-maker**? 

By leveraging data, a company can purchase undervalued assets (vehicles with minor, repairable damage), refurbish them in-house, and resell them at the market baseline for a premium 20% to 45% profit margin. 

I built the **Value Arbitrage Engine** using Python and Pandas to automate this transition. This pipeline transforms raw market data into an automated purchasing strategy.

## How the Engine Works

1. **Data Ingestion & Cleaning:** Processed over 370,000 used car listings, standardizing currencies and operationalizing condition flags.
2. **Establishing Market Baselines:** Grouped data by `Make`, `Model`, and `Year` to calculate the exact median market value of "Excellent" condition vehicles.
3. **Dynamic Repair Matrix:** Built a dynamic cost algorithm estimating refurbishment costs at 15% of the vehicle's market value, avoiding the distortion of flat-rate repair assumptions.
4. **The "Sweet Spot" Filter:** Applied strict business logic to filter out scams and mathematical anomalies. The algorithm isolates vehicles yielding a realistic Return on Investment (ROI) between **20% and 45%** with a minimum gross profit of 100,000 KES.

## Business Impact & Recommendations

As a Sales Operations manager, data is only useful if it dictates profitable action. Based on the outputs of the Arbitrage Engine, I recommend the following roadmap:

### Immediate Actions
* **Deploy Capital on Verified Targets:** The engine automatically outputs a `strong_buy_recommendations.csv`. The purchasing and procurement teams should immediately initiate offers on these pre-vetted, high-margin assets.
* **Integrate Garage APIs:** Transition the 15% dynamic repair assumption into a deterministic model by connecting this Python pipeline directly to the startup's mechanic and parts database.

### Long-Term Strategy
* **Predictive Depreciation:** Expand the algorithm to forecast asset depreciation over time. This will calculate exactly how long a refurbished vehicle can sit on the lot before holding costs eat into the 20% target margin, allowing for dynamic, automated price drops.

## How to Run This Project

1. Clone this repository.
2. Ensure `autos.csv` is located in the root directory and in data folder.
3. Install dependencies: `pip install pandas numpy matplotlib seaborn`
4. Run the Jupyter Notebook to generate the output CSVs and the Profit Spread visualization chart in the `/outputs` folder.

*I am passionate about turning messy data logs into streamlined sales operations and high-margin business strategies. Let's connect!*