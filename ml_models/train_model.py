"""Reproducible baseline model scaffold. Synthetic data is demo-only, not production evidence."""
import json,os
from pathlib import Path
import joblib,numpy as np
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import classification_report,roc_auc_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
out=Path(os.getenv("MODEL_DIR","ml_models/artifacts")); out.mkdir(parents=True,exist_ok=True)
rng=np.random.default_rng(42); n=12000
t=rng.normal(72,12,n).clip(35,120); v=rng.lognormal(.7,.55,n).clip(.3,15); rpm=rng.normal(1450,180,n).clip(0,2200); current=rng.normal(10,2,n).clip(0,30); pressure=rng.normal(5,.8,n).clip(0,12)
X=np.column_stack([t,v,rpm,current,pressure]); y=(((t>95)|(v>7.5)|((rpm<900)&(current>14))|(pressure<2.5))|(rng.random(n)<.025)).astype(int)
Xtr,Xte,ytr,yte=train_test_split(X,y,test_size=.2,random_state=42,stratify=y)
model=make_pipeline(StandardScaler(),RandomForestClassifier(n_estimators=160,max_depth=10,class_weight="balanced",random_state=42,n_jobs=-1)); model.fit(Xtr,ytr)
prob=model.predict_proba(Xte)[:,1]; metrics={"roc_auc":float(roc_auc_score(yte,prob)),"classification_report":classification_report(yte,(prob>=.5).astype(int),output_dict=True),"model_version":"0.1.0-demo","warning":"Synthetic bootstrap data only"}
joblib.dump(model,out/"factorypulse_rf.joblib"); (out/"metrics.json").write_text(json.dumps(metrics,indent=2)); (out/"model_card.json").write_text(json.dumps({"version":"0.1.0-demo","features":["temperature_c","vibration_mm_s","rpm","current_a","pressure_bar"],"training_data":"synthetic bootstrap","warning":"Retrain and validate on labelled historical factory data."},indent=2)); print(json.dumps(metrics,indent=2))
