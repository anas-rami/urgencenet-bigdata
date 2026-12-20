import pandas as pd
import networkx as nx
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

nodes = pd.read_csv("/home/jovyan/data/sub_nodes.csv")
edges = pd.read_csv("/home/jovyan/data/sub_edges.csv")

G = nx.DiGraph()
for _, r in nodes.iterrows():
    G.add_node(r["facility_id"], pr=r["pagerank"], deg=r["degree"])
for _, r in edges.iterrows():
    G.add_edge(r["src"], r["dst"], w=r["weight"])

pos = nx.circular_layout(G)
sizes = [G.nodes[n]["pr"] * 1500 for n in G.nodes]
widths = [0.3 + G[u][v]["w"] / 8 for u, v in G.edges]

fig, ax = plt.subplots(figsize=(10, 8))
nx.draw_networkx_nodes(G, pos, node_size=sizes, node_color="#4C9BE8", alpha=0.9, ax=ax)
nx.draw_networkx_edges(G, pos, width=widths, alpha=0.35, arrows=True,
                       arrowsize=12, connectionstyle="arc3,rad=0.1", ax=ax)
nx.draw_networkx_labels(G, pos, font_size=9, ax=ax)
ax.set_title("GHT-Sud : transferts entre etablissements (taille = PageRank, epaisseur = nb de transferts)")
ax.axis("off")
plt.tight_layout()
plt.savefig("/home/jovyan/data/graph_ght_sud.png", dpi=150)
print("FIN draw_graph")