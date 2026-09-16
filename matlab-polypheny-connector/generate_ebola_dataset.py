import numpy as np
import pandas as pd
import uuid
import json

np.random.seed(42)
N = 100_000

# ─────────────────────────────────────────────────────────────
# 1. Patient IDs
# ─────────────────────────────────────────────────────────────
patient_ids = [str(uuid.uuid4()) for _ in range(N)]

# ─────────────────────────────────────────────────────────────
# 2. Demographics
# ─────────────────────────────────────────────────────────────
age_group = np.random.choice([0, 1, 2], size=N, p=[0.2743, 0.4965, 0.2292])
age = np.where(age_group == 0,
               np.random.randint(5, 19, N),
               np.where(age_group == 1,
                        np.random.randint(18, 41, N),
                        np.random.randint(41, 80, N)))

sex = np.random.binomial(1, 0.5174, N)          # 1=male
healthcare_worker = np.random.binomial(1, 0.10, N)

districts = ['Conakry', 'Gueckedou', 'Monrovia', 'Freetown',
             'Kenema', 'Kailahun', 'Lofa', 'Bong', 'Nimba', 'Macenta']
district = np.random.choice(districts, N)

contact_count = np.where(
    np.random.binomial(1, 0.10, N) == 1,
    0,
    np.random.poisson(3, N)
)
has_source = np.random.binomial(1, 0.85, N)

# ─────────────────────────────────────────────────────────────
# 3. Symptoms (paper prevalences)
# ─────────────────────────────────────────────────────────────
fever                 = np.random.binomial(1, 0.7778, N)
fatigue               = np.random.binomial(1, 0.6493, N)
abdominal_pain        = np.random.binomial(1, 0.6458, N)
headache              = np.random.binomial(1, 0.6285, N)
diarrhea              = np.random.binomial(1, 0.6181, N)
vomiting              = np.random.binomial(1, 0.6076, N)
bleeding              = np.random.binomial(1, 0.1111, N)
difficulty_swallowing = np.random.binomial(1, 0.20,   N)

# ─────────────────────────────────────────────────────────────
# 4. Viral load (paper: median log 6.68, IQR 5.30-7.75)
# ─────────────────────────────────────────────────────────────
viral_load_day1 = np.clip(np.random.normal(6.68, 1.2, N), 2.0, 10.0)

# ─────────────────────────────────────────────────────────────
# 5. Outcome — Cox coefficients from paper, intercept calibrated
#    to ~73% fatality (from known-outcome patients)
# ─────────────────────────────────────────────────────────────
logit = (
    -1.7                                         # calibrated intercept → ~73%
    + 0.012 * age                                # Cox B age
    + 0.298 * viral_load_day1                    # Cox B log viral load
    + 0.433 * diarrhea                           # Cox B diarrhea
    + 0.200 * fatigue                            # significant in paper
    + 0.250 * difficulty_swallowing              # significant OR 3.148
    - 0.300 * (age <= 18).astype(int)            # protective for young
)
prob_death = 1 / (1 + np.exp(-logit))
outcome = np.random.binomial(1, prob_death, N)

print(f"Overall fatality rate:          {outcome.mean():.3f}  (paper: ~0.73)")
print(f"Age >40 fatality rate:          {outcome[age > 40].mean():.3f}  (paper: ~0.79)")
print(f"Age <=18 fatality rate:         {outcome[age <= 18].mean():.3f}  (paper: ~0.58)")
print(f"High viral load (>6) fatality:  {outcome[viral_load_day1 > 6].mean():.3f}")
print(f"Diarrhea fatality:              {outcome[diarrhea == 1].mean():.3f}")

# ─────────────────────────────────────────────────────────────
# 6. SQL table
# ─────────────────────────────────────────────────────────────
sql_df = pd.DataFrame({
    'patient_id':        patient_ids,
    'age':               age,
    'sex':               sex,
    'healthcare_worker': healthcare_worker,
    'outcome':           outcome
})
sql_df.to_csv('/mnt/user-data/outputs/ebola_sql.csv', index=False)
print(f"\nSQL rows: {len(sql_df)}")

# ─────────────────────────────────────────────────────────────
# 7. MongoDB documents — heterogeneous symptom progression
# ─────────────────────────────────────────────────────────────
all_symptoms  = ['fever', 'fatigue', 'abdominal_pain', 'headache',
                 'diarrhea', 'vomiting', 'bleeding', 'difficulty_swallowing']
symptom_probs = np.column_stack([
    fever, fatigue, abdominal_pain, headache,
    diarrhea, vomiting, bleeding, difficulty_swallowing
])

mongo_docs = []
for i in range(N):
    # Fatal cases die fast (median 2 days), survivors stay longer (median 14 days)
    if outcome[i] == 1:
        n_visits = np.random.choice([1, 2, 3], p=[0.60, 0.30, 0.10])
    else:
        n_visits = np.random.choice([2, 3, 4, 5], p=[0.20, 0.40, 0.30, 0.10])

    visit_days = sorted(np.random.choice(range(1, 20), n_visits, replace=False))

    peak_vl = viral_load_day1[i]
    progression = []
    for j, day in enumerate(visit_days):
        if outcome[i] == 1:
            vl = float(np.clip(peak_vl + np.random.normal(0.1 * j, 0.3), 2.0, 10.0))
        else:
            vl = float(np.clip(peak_vl + np.random.normal(0.2 * j - 0.4 * j**1.5, 0.3), 2.0, 10.0))

        visit_symptoms = [
            s for s, p in zip(all_symptoms, symptom_probs[i])
            if np.random.random() < (p * (0.9 if j > 0 else 1.0))
        ]

        progression.append({
            'day':        int(day),
            'viral_load': round(vl, 2),
            'symptoms':   visit_symptoms
        })

    doc = {
        'patient_id':          patient_ids[i],
        'symptom_progression': progression
    }
    if np.random.random() < 0.15:
        complications = np.random.choice(
            ['dehydration', 'renal_failure', 'hemorrhage', 'septic_shock'],
            size=np.random.randint(1, 3), replace=False
        ).tolist()
        doc['complications'] = complications

    mongo_docs.append(doc)

with open('/mnt/user-data/outputs/ebola_mongo.jsonl', 'w') as f:
    for doc in mongo_docs:
        f.write(json.dumps(doc) + '\n')

print(f"MongoDB docs: {len(mongo_docs)}")
print(f"\nSample document:\n{json.dumps(mongo_docs[0], indent=2)}")

# ─────────────────────────────────────────────────────────────
# 8. Graph CSV for Cypher
# ─────────────────────────────────────────────────────────────
infected_by = []
for i in range(N):
    if has_source[i] == 0 or i == 0:
        infected_by.append(None)
    else:
        same_district = np.where(district[:i] == district[i])[0]
        if len(same_district) > 0:
            source_idx = np.random.choice(same_district[-min(50, len(same_district)):])
            infected_by.append(patient_ids[source_idx])
        else:
            infected_by.append(None)

graph_df = pd.DataFrame({
    'patient_id':    patient_ids,
    'district':      district,
    'contact_count': contact_count,
    'infected_by':   infected_by
})
graph_df.to_csv('/mnt/user-data/outputs/ebola_graph.csv', index=False)
print(f"\nGraph rows: {len(graph_df)}")
print(f"With traceable source: {graph_df['infected_by'].notna().sum()}")
print("\nFiles written: ebola_sql.csv, ebola_mongo.jsonl, ebola_graph.csv")
