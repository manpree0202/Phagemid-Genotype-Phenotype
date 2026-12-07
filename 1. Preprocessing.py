import pandas as pd
import dask.dataframe as dd
import os
from tqdm import tqdm

## Setup local dask cluster

cluster = LocalCluster(
    n_workers=4,
    threads_per_worker=1,
    memory_limit="14GB")

from dask.distributed import Client, LocalCluster

cluster = LocalCluster(
    n_workers=4,
    threads_per_worker=1,
    memory_limit="14GB")
    
client = Client(cluster)

## Verify client 
client

## Import original data and retrieve NT sequence and Region boundaries

filenames=os.listdir('Data')

os.listdir()
os.makedirs('reformatted_data_v3')

filenames_err = []
for i in tqdm(filenames):
	try:
		sample_df=pd.read_csv('Data/'+i,header=1)
		sample_df[['sequence_id','sequence','fwr1_start', 'fwr1_end', 'cdr1_start', 'cdr1_end', 'fwr2_start', 'fwr2_end', 'cdr2_start', 'cdr2_end', 'fwr3_start', 'fwr3_end','cdr3_start', 'cdr3_end', 'fwr4_start', 'fwr4_end']].to_csv('reformatted_data_v3/'+i)
	except Exception as e:
		print('Errors with '+i)
		filenames_err.append(i)
		
## Trimming NT sequence

def reformatter_v3(sequence,fr1_start,fr4_end):
	return sequence[int(fr1_start)-1:int(fr4_end)]
	
def reformatter_v3_locls(a,b,c,d,e,f,g,h,i,j,k,l,m,n):
	return [(a,b+1),(c,d+1),(e,f+1),(g,h+1),(i,j+1),(k,l+1),(m,n+1)]

filenames_err = []
loc_ls = ['fwr1_start', 'fwr1_end', 'cdr1_start', 'cdr1_end', 'fwr2_start', 'fwr2_end', 'cdr2_start', 'cdr2_end', 'fwr3_start', 'fwr3_end', 'cdr3_start', 'cdr3_end', 'fwr4_start', 'fwr4_end']

filenames = os.listdir('reformatted_data_v3')

## Excluding synthetic VHH datasets

to_exclude = ["SRR15527222_1_Heavy_Bulk.csv","SRR15527223_1_Heavy_Bulk.csv","SRR15527224_1_Heavy_Bulk.csv",
"SRR27638442_1_Heavy_Bulk.csv","DRR163245_1_Heavy_Bulk.csv","DRR163246_1_Heavy_Bulk.csv","DRR163245_1_Heavy_IGHG2B.csv",
"DRR163246_1_Heavy_IGHG2B.csv","DRR163247_1_Heavy_Bulk.csv","DRR163247_1_Heavy_IGHG2B.csv","DRR163248_1_Heavy_Bulk.csv",
"DRR163248_1_Heavy_IGHG2B.csv","DRR163248_1_Heavy_IGHG2C.csv","DRR163249_1_Heavy_Bulk.csv","DRR163249_1_Heavy_IGHG2B.csv",
"DRR163249_1_Heavy_IGHG2C.csv","DRR378864_1_Heavy_IGHG2B.csv","DRR378864_1_Heavy_Bulk.csv","DRR378865_1_Heavy_Bulk.csv",
"DRR378865_1_Heavy_IGHG2B.csv","DRR378865_1_Heavy_IGHG2C.csv","DRR378866_1_Heavy_Bulk.csv","DRR378866_1_Heavy_IGHG2B.csv",
"DRR378867_1_Heavy_IGHG2B.csv","DRR378867_1_Heavy_Bulk.csv","DRR378868_1_Heavy_IGHG2B.csv","DRR378868_1_Heavy_IGHG2C.csv",
"DRR378866_1_Heavy_IGHG2C.csv","DRR378868_1_Heavy_Bulk.csv"]

filenames = [x for x in filenames if x not in to_exclude]

for i in tqdm(filenames):
	try:
		sample_df=pd.read_csv('reformatted_data_v3/'+i,index_col=0)
		sample_df=sample_df.set_index('sequence_id')
		sample_df=sample_df.dropna()
		sample_df['sequence'] = sample_df.apply(lambda x:reformatter_v3(x['sequence'],x['fwr1_start'],x['fwr4_end']),axis=1)
		sample_df = pd.concat([sample_df['sequence'],sample_df[loc_ls].sub(sample_df[loc_ls].iloc[:, 0], axis=0)],axis=1)
		sample_df['loc_ls'] = sample_df.apply(lambda x:reformatter_v3_locls(x['fwr1_start'],x['fwr1_end'],x['cdr1_start'],x['cdr1_end'],x['fwr2_start'],x['fwr2_end'],x['cdr2_start'],x['cdr2_end'],x['fwr3_start'],x['fwr3_end'],x['cdr3_start'],x['cdr3_end'],x['fwr4_start'],x['fwr4_end']),axis=1)
		sample_df[['sequence','loc_ls']].to_csv('reformatted_data_v4/'+i)
	except Exception as e:
		print('Errors with '+i)
		filenames_err.append(i)

## Combining the data together in a single dataframe and deduplicating
filenames = os.listdir('reformatted_data_v4')

comb_df = pd.concat([pd.read_csv('reformatted_data_v4/'+x,index_col=0) for x in filenames],axis=0)
comb_df.to_csv('combined_df_NT.csv')

comb_df = comb_df.drop_duplicates(subset="sequence", keep="first")
comb_df.to_csv('combined_df_NT_deduplicated.csv')

## Fixing parse issue
def reformatter_v3_locls(a,b,c,d,e,f,g,h,i,j,k,l,m,n):
  return [(a,b+1),(c,d+1),(e,f+1),(g,h+1),(i,j+1),(k,l+1),(m,n+1)]

filenames_err = []
loc_ls = ['fwr1_start', 'fwr1_end', 'cdr1_start', 'cdr1_end', 'fwr2_start', 'fwr2_end', 'cdr2_start', 'cdr2_end', 'fwr3_start', 'fwr3_end', 'cdr3_start', 'cdr3_end', 'fwr4_start', 'fwr4_end']

filenames = os.listdir('reformatted_data_v3')
loc_ls_d = {}
for i in tqdm(filenames):
  try:
    sample_df=pd.read_csv('reformatted_data_v3/'+i,usecols=['sequence_id']+loc_ls,index_col=0)
    sample_df=sample_df.dropna()
    sample_df = sample_df[loc_ls].sub(sample_df[loc_ls].iloc[:, 0], axis=0)
    sample_df['loc_ls'] = sample_df.apply(lambda x:reformatter_v3_locls(x['fwr1_start'],x['fwr1_end'],x['cdr1_start'],x['cdr1_end'],x['fwr2_start'],x['fwr2_end'],x['cdr2_start'],x['cdr2_end'],x['fwr3_start'],x['fwr3_end'],x['cdr3_start'],x['cdr3_end'],x['fwr4_start'],x['fwr4_end']),axis=1)
    loc_ls_d.update(dict(zip(sample_df.index,sample_df['loc_ls'])))
  except Exception as e:
    print('Errors with '+i)
    filenames_err.append(i)

comb_df = pd.read_csv('combined_df_NT_deduplicated.csv',index_col=0)
comb_df['loc_ls'] = comb_df.index.map(loc_ls_d)

## Storing comb_df correctly as a parquet object

import pyarrow as pa

pa.set_cpu_count(4)
pa.set_io_thread_count(4)

comb_df.to_parquet(
    "/comb_df_final.parquet",
    compression="zstd",
    compression_level=1,
)
