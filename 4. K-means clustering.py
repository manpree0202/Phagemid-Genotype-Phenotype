## Performing k-means clustering

from sklearn.cluster import KMeans
import pandas as pd


## Importing enzyme occurrences dataframe for k-means clustering
kmeans_df = pd.read_csv('for_kmeans.csv',index_col=0)

## Scaling
from sklearn.preprocessing import MinMaxScaler
scaler = MinMaxScaler()
scaled_data = pd.DataFrame(scaler.fit_transform(kmeans_df.T),index=kmeans_df.columns,columns=kmeans_df.index).T
scaled_data

## k_Means
from sklearn.cluster import KMeans
from sklearn.metrics import silhouette_score
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns
import distinctipy

def find_optimal_clusters(data, max_k=15):
    silhouette_scores = []
    for i in range(2, max_k+1):
      kmeans = KMeans(n_clusters=i,init='k-means++',max_iter=300, n_init=10, random_state=0)
      labels = kmeans.fit_predict(data)
      silhouette_scores.append(silhouette_score(data, labels))
    plt.plot(range(2, max_k+1), silhouette_scores)
    plt.xlabel('Number of clusters')
    plt.ylabel('Silhouette score')
    plt.title('Silhouette score vs. number of clusters')
    plt.show()

find_optimal_clusters(scaled_data)

## Let's do k-means. Use n_clusters=10 based on silhouette plot
km = KMeans(n_clusters=10)
km = km.fit(scaled_data)

scaled_data['cluster'] = km.labels_
scaled_data.sort_values('cluster',inplace=True)

scaled_data['cluster'] = scaled_data['cluster'].astype(str)

colors_ = distinctipy.get_colors(scaled_data['cluster'].unique().shape[0])
colors_d = dict(zip(scaled_data['cluster'].unique(),colors_))
col_col = pd.DataFrame(scaled_data['cluster'])
col_col['color'] = col_col['cluster'].map(colors_d)
col_col

REGIONS = ['FR1', 'CDR1', 'FR2', 'CDR2', 'FR3', 'CDR3', 'FR4']

sns.clustermap(scaled_data[REGIONS],row_cluster=False,col_cluster=False,
    cmap='Blues',row_colors=col_col['color'],colors_ratio=(0.05,0.05),
    xticklabels=True)

re_ordering = {'0':'03',
               '1':'01',
               '2':'07',
               '3':'04',
               '4':'05',
               '5':'10',
               '6':'02',
               '7':'06',
               '8':'09',
               '9':'08'}

reorder_data = scaled_data.copy()
reorder_data['cluster'] = reorder_data['cluster'].map(re_ordering)
reorder_data.sort_values('cluster',inplace=True)

reorder_data.to_excel('KMeans_scaled_data.xlsx')
cls_d = dict(zip(reorder_data.index,reorder_data['cluster']))
kmeans_df['cluster'] = kmeans_df.index.map(cls_d)

kmeans_df.to_excel('KMeans_Counts_data.xlsx')