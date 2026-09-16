from tabpfn import TabPFNClassifier
import numpy as np
from sklearn.model_selection import train_test_split
from sklearn.metrics import accuracy_score

# Fake Ebola patient data: age, sex, healthcare_worker, viral_load_day1, has_fever, has_bleeding, contact_count
np.random.seed(42)
n = 500

age = np.random.randint(15, 70, n)
sex = np.random.randint(0, 2, n)
healthcare_worker = np.random.binomial(1, 0.1, n)
viral_load = np.random.normal(5.5, 1.2, n)
has_fever = np.random.binomial(1, 0.78, n)
has_bleeding = np.random.binomial(1, 0.2, n)
contact_count = np.random.poisson(3, n)

X = np.column_stack([age, sex, healthcare_worker, viral_load, has_fever, has_bleeding, contact_count])

# Outcome: higher viral load, older age, bleeding → more likely to die
logit = -2 + 0.03 * age + 0.8 * viral_load + 1.2 * has_bleeding
prob_death = 1 / (1 + np.exp(-logit))
y = np.random.binomial(1, prob_death, n)

X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)

clf = TabPFNClassifier()
clf.fit(X_train, y_train)

proba = clf.predict_proba(X_test)
y_pred = (proba[:, 1] > 0.5).astype(int)

print(f"Accuracy: {accuracy_score(y_test, y_pred):.3f}")
print(f"First test patient P(died) = {proba[0, 1]:.3f}")